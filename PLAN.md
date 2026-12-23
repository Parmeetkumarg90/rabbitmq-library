# Implementation Plan: `rabbitmq-library`

A generic, framework-agnostic Node.js (`amqplib`) RabbitMQ library with full TypeScript support, pluggable ORM-agnostic persistence adapters, configurable skip rules, and guaranteed message ordering.

---

## 1. Package Structure & Generic Naming

```text
rabbitmq-library/
├── src/
│   ├── index.ts                        # Public API & TypeScript type exports
│   ├── types/
│   │   ├── config.types.ts             # Required & optional config types with defaults
│   │   ├── message.types.ts            # OutboundMessage, InboundMessage, PoisonMessage, HandlerContext
│   │   ├── adapter.types.ts            # OutboxAdapter, InboxAdapter, LoggerAdapter
│   │   └── consumer.types.ts           # SkipPredicate, OrderingOptions, MessageHandler
│   ├── config/
│   │   └── config-resolver.ts          # Merges user config with defaults & validates required fields
│   ├── connection/
│   │   └── connection-manager.ts       # Shared TCP connection pool, ref counting, reconnect, shutdown
│   ├── topology/
│   │   └── topology-configurer.ts      # Asserts primary, retry (TTL + DLX), and dead-letter queues/exchanges
│   ├── publisher/
│   │   └── message-publisher.ts        # Persistent publish, backpressure check, OutboxAdapter hook
│   ├── consumer/
│   │   ├── message-consumer.ts         # Prefetch, ordering, skip predicates, retry/DLQ routing, ack
│   │   ├── message-dispatcher.ts       # Multi-handler execution, immediate retries, InboxAdapter hook
│   │   └── ordered-queue-runner.ts     # Sequential execution per orderingKey when prefetch > 1
│   ├── dlq/
│   │   └── dead-letter-manager.ts      # Poison message formatting, DLQ publish, admin requeue helper
│   └── utils/
│       └── json-payload-parser.ts      # JSON.parse with jsonrepair fallback
├── package.json
├── tsconfig.json
└── README.md
```

---

## 2. Configuration: Required Fields, Dynamic Overrides & Defaults

- **Required fields (no default — validated at startup, throws if empty):**
  - `appName`: Unique service identifier (used for `retry_endpoint` isolation and DLQ metadata).
  - `connectionUrl`: RabbitMQ connection string (e.g., `amqp://...`).
- **Dynamic fields with sensible defaults (all overridable per-instance or at runtime):**
  - **Connection:** `heartbeatInterval` (`30`), `reconnectDelayMs` (`5000`), `maxReconnectTries` (`3`), `reconnectPolicy` (`true`).
  - **Primary topology:** `primaryExchange` (`app.events`), `primaryExchangeType` (`fanout`), `primaryQueue` (`${appName}.primary`), `primaryBindingKey` (`""`).
  - **Retry topology:** `retryExchange` (`app.retry`), `retryExchangeType` (`direct`), `retryQueue` (`${appName}.retry`), `retryBindingKey` (`${appName}.retry`), `retryMessageTtl` (`10000`).
  - **Dead-letter topology:** `errorExchange` (`app.error`), `errorExchangeType` (`direct`), `errorQueue` (`${appName}.error`), `errorRoutingKey` (`${appName}.dead-letter`).
  - **Reliability:** `prefetchCount` (`10`), `immediateRetries` (`3`), `delayedRetries` (`3`).

---

## 3. Public TypeScript Types (`src/types/`)

Export all types from `src/index.ts` so consumers get full IDE autocomplete and type safety:
- `RabbitMqConfig` (`RequiredRabbitMqConfig & Partial<OptionalRabbitMqConfig>`)
- `OutboundMessage<TPayload>`, `InboundMessage<TPayload>`, `PoisonMessage<TPayload>`
- `MessageHandler<TPayload, TContext>`, `HandlerRegistry`
- `SkipPredicate<TContext>`
- `OrderingOptions` (`{ mode: 'none' | 'strict' | 'keyed'; getOrderingKey?: (msg: InboundMessage) => string }`)
- `OutboxAdapter<TMessage, TContext>`, `InboxAdapter<TContext>`, `LoggerAdapter`

---

## 4. Core Components

### 4.1 Connection Manager (`connection-manager.ts`)
- **Shared connection pool:** Static `sharedConnection` + `connectingPromise` + `activeInstances` counter so multiple publishers/consumers in one process share one TCP connection while each owns its own `Channel`.
- **Auto-reconnect:** Listens to `close` and `error`; waits `reconnectDelayMs`; stops/exits if `reconnectTries > maxReconnectTries`.
- **Graceful shutdown:** Sets `isShuttingDown = true`, clears timers, closes channel, decrements `activeInstances`, and closes `sharedConnection` when `activeInstances === 0`.

### 4.2 Topology Configurer (`topology-configurer.ts`)
- **`configurePublisher()`:** Asserts `primaryExchange` (`durable: true`).
- **`configureConsumer()`:**
  - Asserts `primaryExchange`, `retryExchange`, and `errorExchange` (`durable: true`).
  - Asserts `primaryQueue` (`durable: true`) and binds to `primaryExchange`.
  - Asserts `retryQueue` (`durable: true`) with `deadLetterExchange: primaryExchange`, `messageTtl`, and optional `deadLetterRoutingKey`.
  - Asserts `errorQueue` (`durable: true`) and binds to `errorExchange` with `errorRoutingKey` so poison messages are persisted for admin inspection/requeue.

### 4.3 Message Publisher (`message-publisher.ts`)
- Publishes single messages or batches with `persistent: true`.
- Checks the boolean return of `channel.publish(...)` for backpressure/failure.
- Calls `outboxAdapter.markAsSent(message, context)` on success.

### 4.4 Configurable Skip Predicates (`consumer.types.ts`)
Instead of hardcoding skip logic, `MessageConsumer` accepts a `shouldSkipMessage` hook (or array of predicates):
```ts
export type SkipPredicate<TContext = unknown> = (
  message: InboundMessage,
  context: TContext,
) => boolean | Promise<boolean>;
```
- **Built-in optional helpers** the developer can opt into:
  - `skipIfMissingMessageId`
  - `skipIfUnregisteredType(registeredTypes)`
  - `skipIfDifferentRetryApp(appName)`
- If any predicate returns `true`, the consumer `ack`s the message immediately and skips processing.

### 4.5 Production-Grade Per-Consumer Ordering (`ordered-queue-runner.ts`)
Ordering and `prefetchCount` are configured **per `MessageConsumer` instance** via `ConsumerOptions` (not globally):
```ts
export type OrderingKeyResolver<TContext = unknown> = (
  message: InboundMessage,
  context?: TContext,
) => string | undefined | Promise<string | undefined>;

const consumer = new MessageConsumer({
  prefetchCount: 50, // custom per consumer
  ordering: {
    mode: 'keyed',
    // Fully dynamic: sync or async, using payload, headers, properties, or context.
    // Returning undefined runs the message concurrently without a key chain.
    getOrderingKey: (msg, ctx) => msg.headers['x-tenant-id'] ?? msg.payload.userId,
  },
});
```
1. **`none` (default):** Concurrent processing up to the consumer's `prefetchCount`.
2. **`keyed` (production-grade per-user/entity ordering):**
   - **Memory-safe sequential chains:** Maintains a `Map<string, Promise<void>>` of active chains per `orderingKey` and **deletes the key from the `Map` as soon as its tail promise settles** (preventing memory leaks across millions of users).
   - **Natural backpressure:** The consumer only `ack`s a message *after* its turn in the key's chain completes, so `prefetchCount` accurately bounds total in-flight work.
   - **Multi-worker scaling:** When running multiple pods, pair with an `x-consistent-hash` exchange + sharded queues so all events for a given `orderingKey` route to the same consumer.
3. **`strict`:** Forces `prefetchCount = 1` on that consumer only (for low-throughput single-stream queues).

### 4.6 Message Dispatcher, Retries & Dead-Lettering
- **Safe parsing:** `JSON.parse` → `jsonrepair` → `{}`.
- **Multi-handler dispatch:** Runs all handlers for `message.type` via `Promise.allSettled`.
- **Idempotency:** Checks `inboxAdapter.isProcessed(messageId, handlerName, context)` per handler.
- **Tier 1 (Immediate retries):** Retries each failing handler in-memory up to `immediateRetries` times.
- **Tier 2 (Delayed retries):** If `redelivery_count < delayedRetries`, republishes to `retryExchange` with incremented `redelivery_count`, `retry_endpoint: appName`, and `expiration = (redeliveryCount + 1) * 2000`.
- **Dead-lettering & Admin Requeue (`dead-letter-manager.ts`):**
  - When `redelivery_count >= delayedRetries`, republishes to `errorExchange` with `exception_details` and `endpoint.delivery_metadata`.
  - Provides `requeueFromDlq(poisonMessage, editedPayload?)` to reset `redelivery_count = 0` and republish to the original exchange/routing key.
- **Always `ack` in `finally`** after handling, retrying, or dead-lettering.

---

## 5. ORM-Agnostic Persistence (`OutboxAdapter` & `InboxAdapter`)

The library **never** creates DB tables or depends on any ORM. Apps implement generic interfaces with their own ORM and dynamic columns:
- `OutboxAdapter<TMessage extends BaseOutboxMessage, TContext>`
- `InboxAdapter<TContext>`
