# RabbitMQ Library — End-to-End Event & Function Flow

## Visual Overview

### 1. Publish & Consume Architecture

```mermaid
flowchart LR
  App["App / Outbox"] -->|"publishBatch()"| Pub["MessagePublisher"]
  Pub -->|"assertExchange"| PrimEx["Primary Exchange"]
  PrimEx -->|"binding"| PrimQ["Primary Queue"]
  PrimQ -->|"prefetch + consume"| Cons["MessageConsumer"]
  Cons -->|"keyed / strict / none"| Ord["OrderedQueueRunner"]
  Ord -->|"Promise.allSettled"| Disp["MessageDispatcher"]
  Disp -->|"isProcessed()"| Inbox["InboxAdapter (DB)"]
  Disp -->|"retryable error"| RetryEx["Retry Exchange"]
  RetryEx --> RetryQ["Retry Queue (TTL)"]
  RetryQ -->|"DLX after TTL"| PrimEx
  Disp -->|"max retries / moveToDeadLetter"| DlqEx["Error Exchange"]
  DlqEx --> DlqQ["Error Queue (DLQ)"]
  DlqQ -->|"onDeadLetter()"| Hook["Admin DB / Alert"]
  Hook -->|"requeueFromDlq()"| PrimEx
```

### 2. Consumer Message Lifecycle

```mermaid
sequenceDiagram
  participant RMQ as RabbitMQ
  participant MC as MessageConsumer
  participant OR as OrderedQueueRunner
  participant MD as MessageDispatcher
  participant DLQ as DeadLetterManager

  RMQ->>MC: deliver(raw)
  MC->>MC: parseMessagePayload() + SkipPredicates
  alt Should Skip
    MC->>RMQ: ack(raw)
  else Process
    MC->>OR: run(orderingKey)
    OR->>MD: dispatch(inbound, immediateRetries, actions)
    alt Success (no manual requeue/dlq)
      MC->>RMQ: ack(raw)
    else Failure or actions.requeue()
      alt redeliveryCount < delayedRetries
        MC->>RMQ: publishRetry() -> Retry Exchange
      else Max Retries or actions.moveToDeadLetter()
        MC->>DLQ: sendToDlq() -> Error Exchange + onDeadLetter()
      end
      MC->>RMQ: ack(raw)
    end
  end
```

---

## Flow 1: Startup & Configuration

1. **[src/config/rabbitmq-config.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/config/rabbitmq-config.service.ts)**

   - `resolveRabbitMqConfig(config, overrides?)`
     - Merges user config with optional overrides.
     - Validates required fields (`appName`, `dsn`); throws immediately if empty.
     - Applies defaults for connection, primary/retry/error exchanges & queues, TTL, prefetch, and retry counts.
     - Returns `ResolvedRabbitMqConfig`.
2. **[src/config/rabbitmq-connection.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/config/rabbitmq-connection.service.ts)**

   - `new ConnectionManager(config, logger?)`
     - Stores resolved config and logger (defaults to `console`).
   - `connect()`
     - Calls `getOrCreateSharedConnection()` to reuse or open a single shared TCP `amqplib` connection (using `connectingPromise` to prevent duplicate connections).
     - Increments `ConnectionManager.activeInstances` for reference counting.
     - Attaches `close` (`handleClose()`) and `error` (`handleError()`) listeners for auto-reconnect (`scheduleReconnect()`).
     - Creates a dedicated `amqplib.Channel` for this instance.
     - Resets `reconnectTries = 0` and emits `'connected'` on `this.events`.

---

## Flow 2: Publishing an Event (Producer + Outbox)

1. **[src/producer/producer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/producer/producer.service.ts)**
   - `publishBatch(messages, context?, closeChannelAfter = true)`
     - Calls `connectionManager.connect()` to ensure an active connection and channel.
     - Calls `topologyConfigurer.configurePublisher()`.
2. **[src/config/rabbitmq-configurer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/config/rabbitmq-configurer.service.ts)**
   - `configurePublisher()`
     - Calls `connectionManager.assertExchange(primaryExchange, primaryExchangeType)` (`durable: true`).
     - Calls `configureCustomTopology(config.exchanges, config.queues)` to assert any dynamic exchanges, queues, and bindings (including `arguments` for `headers` exchanges).
3. **[src/producer/producer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/producer/producer.service.ts)**
   - `publishOne(message, context?)` (called for each message in `messages`)
     - Calls `connectionManager.publish({ exchange, routingKey, content, properties })` with `persistent: true`.
     - Checks the boolean return value of `channel.publish(...)`; throws if `false` (backpressure/closed channel).
     - If `outboxAdapter` is provided, calls `outboxAdapter.markAsSent(message, context)`.
     - Logs and returns `false` on error so failed messages remain unsent in the outbox.
   - If `closeChannelAfter` is `true`, calls `connectionManager.closeChannel()`.

---

## Flow 3: Consuming an Event (Consumer → Ordering → Dispatcher → Retry / DLQ)

1. **[src/consumer/consumer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/consumer/consumer.service.ts)**
   - `new MessageConsumer(connectionManager, topologyConfigurer, dispatcher, deadLetterManager, options, logger?)`
     - Resolves per-consumer `prefetchCount` (`1` if `ordering.mode === 'strict'`, else `options.prefetchCount ?? config.prefetchCount`).
     - Normalizes `shouldSkipMessage` predicates.
     - Subscribes to `connectionManager.events.on('connected', () => onConnected())`.
   - `start()` → calls `connectionManager.connect()`, which triggers `onConnected()`.
   - `onConnected()`
     - Calls `channel.prefetch(this.prefetchCount)`.
     - Calls `topologyConfigurer.configureConsumer()`.
2. **[src/config/rabbitmq-configurer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/config/rabbitmq-configurer.service.ts)**
   - `configureConsumer()`
     - Asserts `primaryExchange`, `retryExchange`, and `errorExchange` (`durable: true`).
     - Asserts & binds `primaryQueue` → `primaryExchange`.
     - Asserts & binds `retryQueue` → `retryExchange` with `deadLetterExchange: primaryExchange`, `messageTtl`, and optional `deadLetterRoutingKey`.
     - Asserts & binds `errorQueue` → `errorExchange` with `errorRoutingKey`.
     - Calls `configureCustomTopology(config.exchanges, config.queues)`.
3. **[src/consumer/consumer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/consumer/consumer.service.ts)**
   - `channel.consume(queueName, (raw) => handleDelivery(raw))`
   - `handleDelivery(raw)`
     - Ignores `null` messages.
     - Calls `parseMessagePayload(raw.content)` in **[src/utils/json-payload-parser.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/utils/json-payload-parser.ts)** (`JSON.parse` → `jsonrepair` fallback → `{}`).
     - Builds `InboundMessage` (`messageId`, `type`, `payload`, `headers`, `properties`, `fields`, `raw`).
     - Runs each `SkipPredicate` in `this.skipPredicates` (e.g. `skipIfMissingMessageId`, `skipIfUnregisteredType`, `skipIfDifferentRetryApp` from **[src/index.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/index.ts)**). If any returns `true`, calls `channel.ack(raw)` and returns.
     - If `ordering.mode === 'keyed'`, resolves `orderingKey = await getOrderingKey(inbound, context)`.
4. **[src/consumer/ordered-queue-runner.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/consumer/ordered-queue-runner.service.ts)**
   - `run(orderingKey, task)`
     - If `orderingKey` is `undefined`, runs `task()` immediately/concurrently.
     - Otherwise chains `task()` onto `this.chains.get(orderingKey)` so same-key messages run sequentially, and deletes the key from the `Map` when its tail promise settles.
5. **[src/consumer/message-dispatcher.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/consumer/message-dispatcher.service.ts)**
   - `dispatch(inbound, immediateRetries, context?, actions?)`
     - Looks up all handlers registered for `inbound.type`.
     - Runs all handlers via `Promise.allSettled(...)`:
       - Checks `inboxAdapter.isProcessed(messageId, handlerName, context)` — skips if duplicate.
       - Executes `handler.handleEvent({ messageId, body, context, actions })` in a retry loop up to `immediateRetries` times.
       - Calls `inboxAdapter.markAsProcessed(...)` on success.
     - Collects any rejected errors into `Error[]` and throws them.
6. **[src/consumer/consumer.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/consumer/consumer.service.ts)** (back inside `handleDelivery`)
   - **If `dispatch()` succeeds:**
     - If handler called `actions.requeue(reason?)` → calls `publishRetry(...)`.
     - If handler called `actions.moveToDeadLetter(reason?)` → calls `sendToDeadLetter(...)`.
     - Otherwise → normal completion.
   - **If `dispatch()` throws:**
     - If `actions.ack()` was called → skips retry/DLQ.
     - Else if `actions.moveToDeadLetter()` was called OR `redeliveryCount >= delayedRetries` → calls `sendToDeadLetter(raw, errors)`.
     - Else → calls `publishRetry(raw, redeliveryCount, errors)`.
   - **`publishRetry(raw, redeliveryCount, errors)`:**
     - Increments `headers['redelivery_count']`, sets `headers['retry_endpoint'] = appName`, sets `expiration = (redeliveryCount + 1) * 2000`, and publishes to `retryExchange`.
   - **`sendToDeadLetter(raw, errors)`:**
     - Calls `deadLetterManager.sendToDlq(raw, errors, overrides)` in **[src/dlq/dead-letter.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/dlq/dead-letter.service.ts)**, which formats `PoisonMessage` (`toPoisonMessage`) and publishes to `errorExchange`.
     - Invokes `onDeadLetter(poison, raw, context)` if configured.
   - **`finally`:** Always calls `this.channel?.ack(raw)`.

---

## Flow 4: Admin Requeue from DLQ

1. **[src/dlq/dead-letter.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/dlq/dead-letter.service.ts)**
   - `requeueFromDlq(poisonMessage, editedPayload?)`
     - Reads original `exchange` and `routing_key` from `poisonMessage.headers.endpoint.delivery_metadata`.
     - Removes `exception_details` and resets `redelivery_count = 0`.
     - Calls `connectionManager.publish(...)` with `editedPayload ?? poisonMessage.payload` and `persistent: true`.

---

## Flow 5: Graceful Shutdown

1. **[src/config/rabbitmq-connection.service.ts](file:///home/parmeet-kumar/personal/rabbitmq-library/src/config/rabbitmq-connection.service.ts)**
   - `close()`
     - Sets `isShuttingDown = true` (prevents reconnect loops).
     - Clears any pending `reconnectTimer`.
     - Closes this instance's `channel`.
     - Decrements `ConnectionManager.activeInstances`.
     - If `activeInstances === 0`, closes `ConnectionManager.sharedConnection`.
