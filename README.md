# rabbitmq-library

## 1. Library Description

A production-grade, framework-agnostic Node.js (`amqplib`) RabbitMQ library with TypeScript support, shared connection pooling, two-tier retries, dead-letter queue (DLQ) requeueing, per-consumer keyed ordering, and ORM-agnostic Inbox/Outbox adapters.

---

## 2. All Features

- **Shared Connection & Lifecycle:** One TCP connection per process, separate channels per producer/consumer, auto-reconnect, and clean shutdown.
- **Dynamic Configuration & Defaults:** `appName` and `connectionUrl` are required; all other settings have sensible defaults and can be overridden globally or per consumer.
- **Multiple Dynamic Exchanges, Queues & Bindings:** Declare any number of `exchanges` (`direct`, `fanout`, `topic`, `headers`) and `queues` with multiple `bindings` (including `arguments` for `headers` exchanges) in config.
- **Per-Consumer Overrides:** Each `MessageConsumer` can specify its own `queue`, `prefetchCount`, `retryExchange`, `retryBindingKey`, `errorExchange`, `errorRoutingKey`, `immediateRetries`, and `delayedRetries`.
- **Two-Tier Retries:**
  1. **Immediate (in-memory):** Retries each failing handler up to `immediateRetries` times.
  2. **Delayed (RabbitMQ TTL + DLX):** Republishes to `retryExchange` with `redelivery_count`, `retry_endpoint`, and increasing `expiration` until `delayedRetries` is reached.
- **DLQ & Admin Requeue:** Moves exhausted messages to `errorExchange` / `errorQueue` with full stack traces and original routing metadata; `DeadLetterManager.requeueFromDlq()` resets `redelivery_count` and republishes edited payloads.
- **Handler Actions & `onDeadLetter` Hook:** Handlers can explicitly call `actions.ack()`, `actions.requeue(reason?)`, or `actions.moveToDeadLetter(reason?)`; `onDeadLetter` lets you react when a message enters the DLQ.
- **Configurable Skip Predicates:** Pass custom `shouldSkipMessage(msg, ctx)` functions or use built-in helpers (`skipIfMissingMessageId`, `skipIfUnregisteredType`, `skipIfDifferentRetryApp`).
- **Guaranteed Per-Consumer Ordering:** `none`, `keyed` (dynamic `getOrderingKey` per message with automatic `Map` cleanup), or `strict` (`prefetch = 1`).
- **Malformed JSON Recovery:** Automatic `jsonrepair` fallback when `JSON.parse` fails.
- **Full TypeScript Types:** Strict types exported for config, messages, handlers, adapters, and ordering.

---

## 3. Difference Between `amqplib` and `rabbitmq-library`

| Feature                     | Raw `amqplib`                                       | `rabbitmq-library`                                                                                                |
| --------------------------- | --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| **Connection Pooling**      | Manual connection & channel management              | Shared TCP connection pool with reference counting & per-instance channels                                        |
| **Auto-Reconnect**          | Manual `close`/`error` listeners & timers           | Built-in reconnect with `maxReconnectTries` policy                                                                |
| **Graceful Shutdown**       | Manual channel & connection teardown                | Reference-counted `close()` that closes shared connection when last instance exits                                |
| **Topology Setup**          | Manual `assertExchange`, `assertQueue`, `bindQueue` | Declarative primary, retry (TTL + DLX), DLQ, and **multiple dynamic** exchanges/queues/bindings                   |
| **Retries**                 | None (only basic `nack`/`requeue`)                  | **Two-tier retries**: immediate in-memory retries + delayed RabbitMQ TTL-based retries                            |
| **Dead-Letter Queue (DLQ)** | Manual dead-letter publishing                       | Automatic poison-message formatting (`exception_details`, `endpoint`) + `requeueFromDlq()` helper                 |
| **Message Ordering**        | `prefetch(1)` only (global bottleneck)              | **Per-consumer `keyed` ordering** (`prefetch > 1`, memory-safe sequential chains per dynamic key) + `strict` mode |
| **Idempotency (Inbox)**     | None                                                | ORM-agnostic `InboxAdapter` checked per handler before execution                                                  |
| **Outbox Pattern**          | None                                                | ORM-agnostic `OutboxAdapter` with backpressure check (`channel.publish` boolean)                                  |
| **Message Filtering**       | Manual `if` checks & `ack`s                         | Pluggable `shouldSkipMessage` predicates + built-in helpers                                                       |
| **Malformed JSON**          | `JSON.parse` throws                                 | Automatic `jsonrepair` fallback                                                                                   |
| **TypeScript Types**        | Basic `@types/amqplib`                              | Full strict types for config, messages, handlers, adapters, and ordering                                          |

---

## 4. Installation

```bash
npm install rabbitmq-library
```

---

## 5. Using `resolveRabbitMqConfig` (All Keys & Defaults)

```ts
import { resolveRabbitMqConfig } from "rabbitmq-library";

const config = resolveRabbitMqConfig({
  // --- Required Fields (no defaults) ---
  appName: "orders-service", // Required: unique service identifier
  connectionUrl: "amqp://guest:guest@localhost:5672", // Required: RabbitMQ connection URL

  // --- Connection & Reconnect ---
  username: "guest", // Default: undefined
  password: "guest", // Default: undefined
  heartbeatInterval: 30, // Default: 30 (seconds)
  reconnectDelayMs: 5000, // Default: 5000 (ms)
  maxReconnectTries: 3, // Default: 3
  reconnectPolicy: true, // Default: true

  // --- Primary Topology ---
  primaryExchange: "orders-service.events", // Default: `${appName}.events`
  primaryExchangeType: "fanout", // Default: 'fanout'
  primaryQueue: "orders-service.primary", // Default: `${appName}.primary`
  primaryBindingKey: "", // Default: ''

  // --- Retry Topology ---
  retryExchange: "orders-service.retry", // Default: `${appName}.retry`
  retryExchangeType: "direct", // Default: 'direct'
  retryQueue: "orders-service.retry", // Default: `${appName}.retry`
  retryBindingKey: "orders-service.retry", // Default: `${appName}.retry`
  retryMessageTtl: 10000, // Default: 10000 (ms)

  // --- Dead-Letter (Error) Topology ---
  errorExchange: "orders-service.error", // Default: `${appName}.error`
  errorExchangeType: "direct", // Default: 'direct'
  errorQueue: "orders-service.error", // Default: `${appName}.error`
  errorRoutingKey: "orders-service.dead-letter", // Default: `${appName}.dead-letter`

  // --- Reliability & Prefetch ---
  prefetchCount: 10, // Default: 10
  immediateRetries: 3, // Default: 3
  delayedRetries: 3, // Default: 3

  // --- Dynamic Multiple Exchanges, Queues & Bindings ---
  exchanges: [
    // Default: undefined
    { name: "orders.topic", type: "topic" },
    { name: "events.headers", type: "headers" },
  ],
  queues: [
    // Default: undefined
    {
      name: "orders.shard-1",
      options: { durable: true },
      bindings: [
        { exchange: "orders.topic", routingKey: "order.created" },
        { exchange: "orders.topic", routingKey: "order.updated" },
      ],
    },
    {
      name: "invoices.primary",
      bindings: [
        {
          exchange: "events.headers",
          arguments: { "x-match": "all", type: "invoice", priority: "high" },
        },
      ],
    },
  ],

  // --- Global Dead-Letter Hook ---
  onDeadLetter: async (poisonMessage, raw, context) => {
    // Default: undefined
    console.error(
      "Message entered DLQ:",
      raw.properties.messageId,
      poisonMessage,
    );
  },
});
```

---

## 6. `resolveRabbitMqConfig` Keys Reference

| Key                   | Description                                                                      | Default                   |
| --------------------- | -------------------------------------------------------------------------------- | ------------------------- |
| `appName`             | Unique service/application identifier (used for `retry_endpoint` & DLQ metadata) | **Required (no default)** |
| `connectionUrl`       | RabbitMQ AMQP connection string                                                  | **Required (no default)** |
| `username`            | Optional AMQP username                                                           | `undefined`               |
| `password`            | Optional AMQP password                                                           | `undefined`               |
| `heartbeatInterval`   | AMQP heartbeat interval in seconds                                               | `30`                      |
| `reconnectDelayMs`    | Delay in ms before attempting reconnect                                          | `5000`                    |
| `maxReconnectTries`   | Max reconnect attempts before exiting                                            | `3`                       |
| `reconnectPolicy`     | Whether to enforce `maxReconnectTries`                                           | `true`                    |
| `primaryExchange`     | Default primary exchange name                                                    | `${appName}.events`       |
| `primaryExchangeType` | Default primary exchange type (`direct`, `fanout`, `topic`, `headers`)           | `'fanout'`                |
| `primaryQueue`        | Default primary queue name                                                       | `${appName}.primary`      |
| `primaryBindingKey`   | Routing/binding key for primary queue                                            | `''`                      |
| `retryExchange`       | Default retry exchange name                                                      | `${appName}.retry`        |
| `retryExchangeType`   | Default retry exchange type                                                      | `'direct'`                |
| `retryQueue`          | Default retry queue name                                                         | `${appName}.retry`        |
| `retryBindingKey`     | Routing/binding key for retry queue                                              | `${appName}.retry`        |
| `retryMessageTtl`     | TTL in ms before retry queue dead-letters back to primary                        | `10000`                   |
| `errorExchange`       | Default DLQ exchange name                                                        | `${appName}.error`        |
| `errorExchangeType`   | Default DLQ exchange type                                                        | `'direct'`                |
| `errorQueue`          | Default DLQ queue name                                                           | `${appName}.error`        |
| `errorRoutingKey`     | Routing key used when publishing to DLQ                                          | `${appName}.dead-letter`  |
| `prefetchCount`       | Default consumer prefetch limit                                                  | `10`                      |
| `immediateRetries`    | In-memory retry attempts per delivery                                            | `3`                       |
| `delayedRetries`      | Delayed RabbitMQ retry cycles before DLQ                                         | `3`                       |
| `exchanges`           | Additional dynamic exchanges to assert                                           | `undefined`               |
| `queues`              | Additional dynamic queues & bindings (with optional `arguments`)                 | `undefined`               |
| `onDeadLetter`        | Global callback invoked when a message enters the DLQ                            | `undefined`               |

---

## 7. How to Publish Messages (All Arguments & Options)

```ts
import {
  ConnectionManager,
  TopologyConfigurer,
  MessagePublisher,
} from "rabbitmq-library";

const connection = new ConnectionManager(config);
const topology = new TopologyConfigurer(connection);
const publisher = new MessagePublisher(
  connection,
  topology,
  outboxAdapter,
  logger,
);

// Publish a batch (connects, asserts topology, publishes, marks outbox, closes channel)
const publishedCount = await publisher.publishBatch(
  [
    {
      messageId: "msg-101",
      type: "order.created",
      body: { orderId: "ord-1", userId: "u-123", total: 99.5 },
      exchange: "orders.topic", // optional: defaults to config.primaryExchange
      routingKey: "order.created", // optional: defaults to ''
      properties: {
        // optional: amqplib.Options.Publish
        correlationId: "corr-1",
        headers: { "x-tenant-id": "tenant_1" },
      },
    },
  ],
  { schema: "tenant_1" }, // optional: context passed to OutboxAdapter
  true, // optional: closeChannelAfter (default: true)
);

// Or publish a single message on an already-open channel
const ok = await publisher.publishOne(
  {
    messageId: "msg-102",
    type: "order.updated",
    body: { orderId: "ord-1", status: "PAID" },
  },
  { schema: "tenant_1" },
);
```

---

## 8. How to Consume Messages (All Arguments & Options)

### 8.1 Normal Message Consumption

By default, register a handler in `MessageDispatcher` and start `MessageConsumer`. Returning normally auto-acks; throwing an error triggers immediate + delayed retries and eventually moves the message to the DLQ:

```ts
import {
  MessageConsumer,
  MessageDispatcher,
  DeadLetterManager,
} from "rabbitmq-library";

const dispatcher = new MessageDispatcher({
  "order.created": [
    {
      getHandlerName: () => "OrderCreatedHandler",
      handleEvent: async ({ messageId, body }) => {
        console.log("Processing order:", messageId, body.orderId);
      },
    },
  ],
});

const dlq = new DeadLetterManager(connection);
const consumer = new MessageConsumer(connection, topology, dispatcher, dlq);
await consumer.start();
```

### 8.2 Full `ConsumerOptions` (Queue, Prefetch, Retry/DLQ Overrides, Ordering, Skip Predicates, `onDeadLetter`)

```ts
import {
  skipIfMissingMessageId,
  skipIfUnregisteredType,
  skipIfDifferentRetryApp,
} from "rabbitmq-library";

const advancedConsumer = new MessageConsumer(
  connection,
  topology,
  dispatcher,
  dlq,
  {
    queue: "orders.shard-1", // override target queue
    prefetchCount: 50, // custom prefetch for this consumer
    retryExchange: "orders.retry", // override retry exchange
    retryBindingKey: "orders.shard-1.retry", // override retry routing key
    errorExchange: "orders.error", // override DLQ exchange
    errorRoutingKey: "orders.shard-1.dlq", // override DLQ routing key
    immediateRetries: 3, // override immediate retries
    delayedRetries: 5, // override delayed retries
    context: { schema: "tenant_1" }, // custom context for handlers/adapters
    shouldSkipMessage: [
      // skip predicates (ack & skip if true)
      skipIfMissingMessageId,
      skipIfUnregisteredType(dispatcher.getRegisteredTypes()),
      skipIfDifferentRetryApp(config.appName),
    ],
    ordering: {
      mode: "keyed", // 'none' | 'keyed' | 'strict'
      getOrderingKey: (msg, ctx) =>
        msg.payload.userId ? String(msg.payload.userId) : undefined,
    },
    onDeadLetter: async (poisonMessage, raw, ctx) => {
      // Per-consumer DLQ callback
      console.error(
        "DLQ:",
        raw.properties.messageId,
        poisonMessage.headers.exception_details,
      );
    },
  },
  logger,
);

await advancedConsumer.start();
```

### 8.3 Linking Primary, Retry & DLQ by Exchange Type

| Exchange Type | How It Routes                                         | Retry → Primary Setup                                                                                                     |
| ------------- | ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| **`direct`**  | Exact `routingKey` match                              | Set `deadLetterRoutingKey` to the primary queue's exact `routingKey`.                                                     |
| **`fanout`**  | Ignores routing keys; broadcasts to all bound queues  | Set `deadLetterExchange` to the fanout exchange (no `deadLetterRoutingKey` needed).                                       |
| **`topic`**   | Wildcard pattern match (`*` = 1 word, `#` = 0+ words) | Set `deadLetterRoutingKey` to a concrete key matching the primary queue's pattern (e.g. `'order.created'`).               |
| **`headers`** | Matches message headers (`x-match: 'all' \| 'any'`)   | Pass `arguments` on the queue binding; set `deadLetterExchange` to the headers exchange (headers are preserved on retry). |

### 8.4 Handler Actions (`ack`, `requeue`, `moveToDeadLetter`)

Each `MessageConsumer` creates `actions` per message delivery. Choosing an action in one consumer only affects that delivery and runs the library's built-in flow:

| Action                                  | When to Use                                                              | What Happens Under the Hood                                                                                                                                                        |
| --------------------------------------- | ------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **None (default)**                      | Normal processing or standard error handling                             | Normal return → `ack` in `finally`. Thrown error → runs `immediateRetries`, then routes to `retryExchange` or `errorExchange` based on `delayedRetries`, then `ack`s in `finally`. |
| **`actions.ack()`** | Force-acknowledge and drop without retrying (even if an error is thrown) | **Immediately** `ack`s the message and marks it `settled` so `publishRetry`, `sendToDlq`, and `finally` won't run. |
| **`actions.requeue(reason?)`** | Immediately schedule a delayed retry (e.g. rate-limited) | **Immediately** publishes to `retryExchange` with `redelivery_count + 1` and `expiration`, `ack`s the original, and marks it `settled`. |
| **`actions.moveToDeadLetter(reason?)`** | Poison/invalid message that should never be retried | **Immediately** publishes to `errorExchange` (`sendToDlq`), invokes `onDeadLetter` hook, `ack`s the original, and marks it `settled`. |

#### Example: `actions.ack()`

```ts
handleEvent: async ({ body, actions }) => {
  if (body.obsolete) {
    actions?.ack();
    return;
  }
};
```

#### Example: `actions.requeue(reason?)`

```ts
handleEvent: async ({ body, actions }) => {
  if (body.rateLimited) {
    actions?.requeue("Upstream rate limit hit");
    return;
  }
};
```

#### Example: `actions.moveToDeadLetter(reason?)`

```ts
handleEvent: async ({ body, actions }) => {
  if (!body.orderId) {
    actions?.moveToDeadLetter("Missing required orderId");
    return;
  }
};
```

---

## 9. How to Implement Inbox & Outbox Tables (ORM-Agnostic)

`rabbitmq-library` **never** creates database tables or depends on any ORM. Instead, you implement `OutboxAdapter` and `InboxAdapter` using your own ORM (Prisma, MikroORM, TypeORM, Drizzle, or raw SQL) and any custom/dynamic columns you need.

### 9.1 Outbox Table (`OutboxAdapter`)

```ts
import {
  MessagePublisher,
  type BaseOutboxMessage,
  type OutboxAdapter,
} from "rabbitmq-library";

// Extend BaseOutboxMessage with your own dynamic DB fields
interface MyOutboxRow extends BaseOutboxMessage {
  id: string;
  tenantId: string;
}

const outboxAdapter: OutboxAdapter<MyOutboxRow, { schema: string }> = {
  async markAsSent(message, context) {
    await db.outbox.update({
      where: { id: message.id, schema: context?.schema },
      data: { status: "SENT", sentAt: new Date() },
    });
  },
};

const publisher = new MessagePublisher(connection, topology, outboxAdapter);
await publisher.publishBatch(pendingOutboxRows, { schema: "tenant_1" });
```

### 9.2 Inbox Table (`InboxAdapter`)

```ts
import { MessageDispatcher, type InboxAdapter } from "rabbitmq-library";

const inboxAdapter: InboxAdapter<{ schema: string }> = {
  async isProcessed(messageId, handlerName, context) {
    const existing = await db.inbox.findFirst({
      where: { messageId, handlerName, schema: context?.schema },
    });
    return Boolean(existing);
  },
  async markAsProcessed(messageId, handlerName, metadata, context) {
    await db.inbox.create({
      data: { messageId, handlerName, metadata, schema: context?.schema },
    });
  },
};

const dispatcher = new MessageDispatcher(handlers, inboxAdapter);
```
