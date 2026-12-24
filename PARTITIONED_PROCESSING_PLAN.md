# Plan: Partitioned Message Processing Pattern

## 1. Goal
Guarantee **strict per-key message ordering** (e.g., per `userId`, `orderId`, or `tenantId`) across **multiple worker instances/pods** while maintaining high parallel throughput across millions of keys.

---

## 2. Architecture Overview

```mermaid
flowchart LR
  Pub["MessagePublisher"] -->|"partitionKey (e.g. userId)"| Router["Partition Router / Exchange"]
  Router -->|"hash(key) % N == 0"| Q0["orders.p0"]
  Router -->|"hash(key) % N == 1"| Q1["orders.p1"]
  Router -->|"hash(key) % N == N-1"| QN["orders.pN-1"]
  Q0 -->|"prefetch=1"| C0["Consumer Worker 0"]
  Q1 -->|"prefetch=1"| C1["Consumer Worker 1"]
  QN -->|"prefetch=1"| CN["Consumer Worker N-1"]
```

- **Same key → same partition queue → same consumer:** All events for `user_123` always land on the same partition queue and are processed sequentially (`prefetch = 1` per partition).
- **Different keys → different partitions:** `N` partitions process in parallel across pods/workers.

---

## 3. Two Routing Strategies

1. **Library-Side Deterministic Hashing (Zero RabbitMQ Plugins Required — Recommended Default):**
   - Uses a standard `direct` exchange.
   - `MessagePublisher` computes `partition = hash(partitionKey) % partitionCount` (e.g., FNV-1a 32-bit hash) and publishes with `routingKey = "${partitionPrefix}.${partition}"`.
   - Works on every RabbitMQ installation out of the box.
2. **Broker-Side `x-consistent-hash` Exchange (Optional):**
   - Uses RabbitMQ's `rabbitmq_consistent_hash_exchange` plugin.
   - Publisher sets `routingKey = partitionKey`, and RabbitMQ hashes it to one of `N` bound queues (each bound with weight `"1"`).

---

## 4. Implementation Steps

### Step 1: Add Partition Types (`src/types/config.types.ts` & `src/types/message.types.ts`)
- Add `PartitionConfig`:
  - `enabled: boolean`
  - `strategy: 'hash-direct' | 'consistent-hash'` (default `'hash-direct'`)
  - `partitionCount: number` (e.g., `8` or `16`)
  - `exchange: string`
  - `queuePrefix: string` (creates `${queuePrefix}.p0` ... `${queuePrefix}.p{N-1}`)
  - `singleActiveConsumer?: boolean` (sets `x-single-active-consumer: true` on each partition queue so standby pods automatically take over if a worker dies)
- Add optional `partitionKey?: string` to `BaseOutboxMessage` / `OutboundMessage`.

### Step 2: Topology Setup (`src/config/rabbitmq-configurer.service.ts`)
- Add `configurePartitions(partitionConfig)`:
  - Asserts the partition exchange (`direct` or `x-consistent-hash`).
  - Loops `0 .. partitionCount - 1` to assert each partition queue (`durable: true`, optional `x-single-active-consumer: true`) and bind it to the partition exchange.

### Step 3: Publisher Routing (`src/producer/producer.service.ts`)
- Add `resolvePartitionRoutingKey(partitionKey, partitionConfig)`:
  - In `hash-direct` mode: `const idx = fnv1a32(partitionKey) % partitionCount;` → returns `${queuePrefix}.p${idx}`.
  - In `consistent-hash` mode: returns `partitionKey` directly.
- If `message.partitionKey` is provided, automatically route to the partition exchange & resolved routing key.

### Step 4: Consumer Partition Assignment (`src/consumer/consumer.service.ts`)
- Allow `ConsumerOptions` to accept `partitionIndex?: number` (or `partitionIndices?: number[]`) so a worker can subscribe to specific partition(s) (e.g., `orders.p0`, `orders.p1`) with `prefetchCount: 1` per partition.
- With `x-single-active-consumer: true`, multiple pods can bind to all partitions, and RabbitMQ guarantees **only one active consumer** processes each partition at a time, with automatic failover.

### Step 5: Retry & DLQ Compatibility
- Each partition's retry queue can dead-letter back to the **same partition** (`deadLetterExchange: partitionExchange`, `deadLetterRoutingKey: "${queuePrefix}.p${idx}"`) so retried messages stay in their partition.

---

## 5. Operational Notes
- **Choosing `partitionCount`:** Pick a fixed power of 2 or composite number (e.g., `8`, `16`, `32`) up front; changing `partitionCount` later remaps keys.
- **Failover:** Enable `singleActiveConsumer: true` so standby workers automatically take over a partition if a pod crashes.
