# CQRS with drift protection on PostgreSQL and Kafka: idempotence by version

A small Java example of CQRS with separate PostgreSQL databases for writes and reads, connected by Kafka. A
reconciler detects and corrects changes that never reach the read side.

It applies the design of the sibling project [cqrs-drift-reconciler](https://github.com/walshe/cqrs-drift-reconciler),
which uses in-memory databases and needs no setup. Start there for the basic idea; come here to see it survive real failures.

Repeated events are ignored by comparing **versions**. A second sibling,
[cqrs-drift-reconciler-kafka-event-id-idempotence](https://github.com/walshe/cqrs-drift-reconciler-kafka-event-id-idempotence),
shows the alternative, **event ids**, with events that describe changes. See [Version or event id?](#version-or-event-id) for the difference.

## Run it

Requires Java 21+, Maven and Docker.

```bash
docker compose up -d --wait   # start two PostgreSQL databases and Kafka
mvn -q compile exec:java      # run the demo, as often as you like
docker compose down -v        # stop everything and delete the data
```

```bash
mvn clean verify              # run the tests; they start their own containers
```

The services use ports 15432, 15433 and 19092, and accept connections only from this machine.

The demo makes the stores drift apart in four ways and shows both stores before and after each repair:

| Failure | How the demo causes it | Drift |
|---|---|---|
| Stopped consumer | Closes the consumer, then changes a price | `MISSED_UPDATE` |
| Skipped offsets | Moves the consumer group past a deletion | `MISSED_DELETE` |
| Dead-lettered event | Makes the projection fail for one product | `MISSED_UPDATE` |
| Manual edit | Changes a read row with SQL | `CORRUPTED` |

Its exit status is 0 if the stores match at the end, 1 if they differ or a step fails, and 2 if a database or Kafka
cannot be reached.

## How it works

```mermaid
flowchart LR
    C([Commands]) --> H[ProductCommandHandler]
    H -->|one transaction| W[(Write DB<br/>products + outbox)]
    W --> R[OutboxRelay]
    R --> K[[Kafka<br/>product-changes]]
    K --> E[ProductEventConsumer]
    E --> V[(Read DB<br/>product_view)]
    E -->|cannot be processed| D[[Kafka<br/>product-changes.dlt]]
    V --> Q[ProductQueries]
    Q --> A([Query results])
    W -.->|current state| X[Reconciler]
    V -.->|current state| X
    X -.->|repair| V
```

No transaction spans two systems. Instead, each step finishes its own work before it confirms the previous one, so
a crash at any point causes a repeat, never a loss:

```mermaid
sequenceDiagram
    participant H as CommandHandler
    participant W as Write DB
    participant O as OutboxRelay
    participant K as Kafka
    participant E as Consumer
    participant V as Read DB

    H->>W: commit product v2 + event v2
    O->>W: read pending events
    O->>K: send event v2
    K-->>O: acknowledged
    O->>W: mark event published
    Note over O,W: Crash before this?<br/>The event is sent again.
    E->>K: poll
    K-->>E: event v2
    E->>V: upsert, only if the row is older than v2
    E->>K: commit offset
    Note over E,K: Crash before this?<br/>The event is delivered again.
```

### At least once, applied idempotently

Both the relay and the consumer deliver **at least once**, so the same event can arrive twice. Applying it is
**idempotent**: every event carries a version, and the read store only ever moves a row forward.

```sql
INSERT INTO product_view (...) VALUES (...)
ON CONFLICT (id) DO UPDATE SET ...
WHERE product_view.version < excluded.version
```

- **It relies on full-state events.** Skipping an old event is safe only because the newer one contains everything.
- **It protects only the read row.** A side effect such as sending an email would need its own protection.
- **The producer's `enable.idempotence` is not enough.** It removes duplicates caused by Kafka's internal retries, but
  not an event that the relay sends again in a later run.
- **The dead-letter topic can contain duplicates too**, so anything that replays it must expect them.

### Version or event id?

The common alternative is to store the id of every processed event and skip ids seen before.

| | Version (this project) | Event id |
|---|---|---|
| Event contains | The full state: "price is 39.99, v3" | Can be a change: "5 received" |
| Same event twice | Ignored | Ignored |
| v2 arrives after v3 | Ignored | Applied: wrong for full state, right for a change |
| Late event after a repair | Ignored | Applied, unless the repair also recorded its id |
| Extra storage | None | One row per event, which must be kept or cleaned up with care |

**Use a version** when an event describes the whole state of one thing, as here. Event ids alone would be wrong: they
stop repeats, but a late v2 has an unseen id and would overwrite v3, or undo a repair by the reconciler.

**Use event ids** when events are changes that must each count exactly once, or when they have no version to compare.
Ids do not fix the order, so the order must not matter (as when adding quantities) or must be guaranteed.

The events here already have a natural unique id, product id + version, which the outbox enforces.

### When something fails

| Failure | What happens |
|---|---|
| Kafka is down | Commands still succeed. Events stay `PENDING` until Kafka is back, however long that takes. |
| Kafka can never accept an event, e.g. too large | The event is marked `FAILED`; the others continue. |
| Read database is down | The consumer goes back to the same event and waits. Nothing is dead-lettered. |
| Event is malformed | It goes to the dead-letter topic at once. |
| Applying an event fails for another reason | After 3 attempts it goes to the dead-letter topic. |
| Dead-letter topic cannot be written | The offset is not committed, so the event is processed again. |
| A change never arrives, for whatever reason | The reconciler repairs the read row from the write store. |

An outage and a bad event need opposite responses. Skipping events during an outage would lose all of them, and
waiting for a bad event would block its partition forever.

```mermaid
flowchart TD
    P([Event from Kafka]) --> J{Valid event?}
    J -->|no| DL[Send to dead-letter topic]
    J -->|yes| AP[Apply to read store]
    AP -->|success| CO([Commit offset])
    AP -->|database unavailable| SK([Seek back, pause,<br/>retry without limit])
    AP -->|other error| AT{Third attempt?}
    AT -->|no| AP
    AT -->|yes| DL
    DL -->|acknowledged| CO
    DL -->|not acknowledged| SK
```

### Reconciliation

The reconciler compares what the stores contain, not which events were sent, so the cause of the drift does not
matter.

| Type | Meaning | Repair |
|---|---|---|
| `MISSED_INSERT` | No read row for a product | Insert it |
| `MISSED_UPDATE` | Read row is older than a live product | Replace it |
| `MISSED_DELETE` | Read row is older than a deletion | Mark it deleted |
| `CORRUPTED` | Same version, different contents | Replace it |
| `AHEAD` | Read version is higher than the write version | Replace it |
| `PHANTOM` | Read row for a product that never existed | Remove it |

It walks through the ids in batches:

```mermaid
flowchart TD
    S([Start]) --> B[Find the N-th next id in each store;<br/>the lower one ends the batch]
    B --> R1[Read the range from the read store]
    R1 --> R2[Read the range from the write store]
    R2 --> C[Classify differences and repair them]
    C --> M{More ids left?}
    M -->|yes| B
    M -->|no| F([Report])
```

- **Read store first:** every read row comes from a committed write, so the later write query must find it at the same
  or a newer version. The other order could report false `PHANTOM` and `AHEAD` drift.
- **Compare-and-set repair:** a repair applies only if the row is still at the version that was observed. Otherwise it
  is `SKIPPED` and checked again on the next run.
- **Grace period:** a missing change is reported only once it is older than this, since it may still be on its way.
- **Tombstones:** deleted products keep a hidden row, so a late event cannot bring one back.

## Differences from the sibling project

| | Sibling | Here |
|---|---|---|
| Stores | Two in-memory H2 databases | Two PostgreSQL databases |
| Transport | In-process call | Kafka topic with 3 partitions |
| Failures | Injected | Mostly real: stopped consumer, moved offsets, SQL edit |
| Relay gives up | After 3 attempts | Only if the event itself is the problem |
| Projection | Update, insert, update | One `INSERT ... ON CONFLICT` statement |
| Failing event | Marked failed in the outbox | Dead-letter topic |
| Reconciler | Loads both stores | Reads bounded batches |

The projects share no code, so either can be read or changed on its own.

## Where to start reading

1. `Demo`: the story from start to finish
2. `messaging/OutboxRelay`: when an event counts as published
3. `messaging/ProductEventConsumer`: when an offset may be committed
4. `query/ReadStore`: the guarded writes
5. `reconcile/Reconciler`: batched detection and repair

## Known limits

- If the consumer falls behind by more than the grace period, the reconciler repairs rows whose events are still
  queued. That is safe but noisy. Set the grace period above the normal lag; the demo's 300 ms is deliberately short.
- A product updated more often than the grace period can hide drift until a later event arrives or updates pause.
- Dead-lettered events are only logged and are never replayed. The reconciler hides their effect, so a real system
  should alert on them, and on drift reports.
- Every run compares all rows. For very large stores, compare checksums of id ranges first.
- Memory for comparison is bounded, but the report lists every discrepancy and grows with them.
- The write store is assumed to be right. If it is restored from an old backup, the read store will follow it.
- Tombstones and outbox rows are never cleaned up. Tombstones must outlive the longest possible event delay.
- There is one broker, no encryption and a password in plain text. This is a local example, not a deployment.
