## Context

This project applies the design of the sibling `cqrs-example-with-drift-protection` to PostgreSQL and Kafka. The core carries over: transactional outbox, full-state events, version guards, tombstones, and a reconciler that compares state and repairs by compare-and-set. This document covers what changes. See `proposal.md` for motivation and `specs/` for required behavior.

Kafka makes delivery durable, but does not rule out drift. Offsets can be moved, records can expire before they are read, a failing event can be dead-lettered, and the read database can be edited or restored. The reconciler covers those cases.

## Goals / Non-Goals

**Goals:**
- Show correct acknowledgement, offset and transaction boundaries in plain code.
- Cause drift through real failures, not only simulated ones.
- Keep the code close to the sibling project, so the two can be compared.

**Non-Goals:**
- Spring, Debezium, Kafka Streams, a schema registry or exactly-once transactions.
- HTTP API, UI, authentication, encryption or a multi-broker cluster.
- Automatic replay of the dead-letter topic.
- Tombstone or outbox cleanup.

## Decisions

### Architecture

```
 commands                                                          queries
    |                                                                 ^
    v                                                                 |
 WRITE DB (Postgres)                                           READ DB (Postgres)
 products + outbox                                              product_view
    |        |                                                    ^        ^
    |        v                                                    |        |
    |   OutboxRelay --> Kafka: product-changes --> ProductEventConsumer    |
    |                                                    |                 |
    |                                                    v                 |
    |                                         product-changes.dlt          |
    |                                                                      |
    +-------------------------> Reconciler --------------------------------+
                 compare in batches, repair by compare-and-set
```

All components run in one Java process on separate threads, and share no state other than the databases and Kafka.

### 1. Separate project with copied code
Classes are copied from the sibling project and adapted. A shared module would couple a deliberately small example to this one.

### 2. Plain clients
Use `kafka-clients`, the PostgreSQL driver with a HikariCP pool, and Jackson. The consumer's poll loop and offset commits are the main thing to learn here, and Spring Kafka would hide them.

### 3. Local infrastructure
Docker Compose runs `postgres:18.7` twice and `apache/kafka:4.4.0` once in KRaft mode, with health checks. Ports are bound to `127.0.0.1`: 15432 (write), 15433 (read) and 19092 (Kafka), which avoids the usual defaults. Data lasts until `docker compose down`.

The application creates its tables if absent and its topics if missing: `product-changes` with 3 partitions and `product-changes.dlt` with 1. Automatic topic creation is off, so a mistyped name fails visibly.

### 4. Relay: polling, with outages kept apart from bad events
Each run reads up to 100 `PENDING` rows in sequence order, sends them, waits for each acknowledgement, and then marks them. The producer uses `acks=all` and idempotence, with timeouts of a few seconds.

- **Event-specific errors** (record too large, serialization): mark the event `FAILED`.
- **Anything else:** leave the event `PENDING` and end the run.

This differs from the sibling project, which gives up after three attempts. Here that would turn a short Kafka outage into permanently failed events, so the `attempts` column is dropped.

A crash after acknowledgement, or a second relay, only produces duplicates, which the version guard ignores.

*Alternative:* Debezium reads the database log, giving lower latency without polling. It adds Kafka Connect and hides the step this example demonstrates.

### 5. Keyed events, without relying on order
Records are JSON keyed by product id, so one product's events share a partition and normally arrive in order. Retries across relay runs can still reorder them. Correctness therefore rests on full-state events and the version guard, not on Kafka ordering.

### 6. Consumer: manual commits and two kinds of failure
Auto-commit is off and `auto.offset.reset` is `earliest`. One thread polls, applies records in order, and commits after each batch. Values are read as bytes and parsed in application code, because a failure inside a Kafka deserializer would block `poll()` on the bad record.

| Failure | Response |
|---|---|
| Malformed event | Dead-letter immediately |
| Read store unavailable (connection errors, shutdown, too many connections) | Commit completed work, seek back to the event, pause briefly, retry without limit |
| Any other error | Retry up to 3 attempts, then dead-letter |

Treating an outage as an ordinary error would dead-letter every event that arrived during it. The pause stays far below `max.poll.interval.ms`, so the consumer keeps its partitions.

The dead-letter send must be acknowledged before the original offset is committed. The reconciler then repairs the affected product, so replay is not needed to restore its state.

### 7. Atomic upsert
The sibling's update/insert/update sequence becomes one PostgreSQL statement:

```sql
INSERT INTO product_view (...) VALUES (...)
ON CONFLICT (id) DO UPDATE SET ...
WHERE product_view.version < excluded.version
```

Repairs of missing rows use `ON CONFLICT DO NOTHING`. This also matters because a duplicate-key error in PostgreSQL aborts the surrounding transaction.

### 8. Batched reconciliation
The reconciler walks the id space in ranges:

1. Find the N-th id after the cursor in each store, and use the lower as the upper bound. If neither store has N more ids, the last range is unbounded.
2. Read that range from the **read store**.
3. Read the same range from the **write store**.
4. Classify and repair, then move the cursor to the upper bound.

Bounding by both stores keeps a batch small even if one store is empty or full of phantoms. Reading the read store first in every range preserves the sibling's guarantee: scan timing cannot cause `AHEAD` or `PHANTOM`.

PostgreSQL orders UUIDs by unsigned bytes, while Java's `UUID.compareTo` is signed. Bounds are therefore compared by their text form, which matches PostgreSQL.

*Alternative:* Comparing checksums per range transfers less data and suits very large stores. It adds a second code path, so it is left as the next step.

### 9. Grace period and consumer lag
If the consumer falls behind by more than the grace period, the reconciler repairs rows whose events are still queued. This is safe, because those events are then ignored as stale, but the reports are noisy. A real deployment should set the grace period above normal lag. The demo uses this behavior on purpose.

### 10. Faults
Most demo faults use real mechanisms: closing the consumer, moving group offsets with the Kafka admin client while it is stopped, and editing the read table with SQL. The dead-letter case uses a small wrapper that makes the projector fail for one chosen product. It is off by default.

### 11. Testcontainers
Integration tests share one set of containers per test run. Each test uses its own databases, topics and consumer group. Outage tests use dedicated containers, so they cannot disturb other tests. Tests wait on conditions with a timeout, not fixed sleeps, and time-dependent reconciler tests use an injected `Clock`.

### Code layout

```
docker-compose.yml
src/main/java/example/cqrs/
  Main, Demo, Application, Settings, BackgroundWorkers, Database
  command/     commands, Product, ProductCommandHandler, WriteStore
  messaging/   ProductEvent, EventJson, OutboxEntry, OutboxRelay,
               ProductEventConsumer, DeadLetterPublisher, Topics
  query/       ProductView, ReadStore, Projector, ProductQueries
  reconcile/   Reconciler, DriftType, DriftReport
```

## Risks / Trade-offs

- **[Docker is required and tests are slower]** → The sibling project remains the version that needs no setup.
- **[One failing event delays others on its partition while it is retried]** → Attempts are limited to 3 with short pauses.
- **[The dead-letter topic could be ignored because drift repairs itself]** → Each dead-lettered event is logged as a warning. Production systems should alert on them.
- **[Reports grow with the amount of drift]** → Comparison memory is bounded, but every discrepancy is listed. Rebuilding an empty store therefore produces a long report.
- **[Compose credentials are in plain text]** → They are for local use only, and ports are bound to the local machine.
- **[Testcontainers has not been tried with these image versions]** → The first implementation step starts all containers, before anything depends on them.
- **[The reconciler assumes the write store is correct]** → Deliberate, as in the sibling project.
