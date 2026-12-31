## Why

The sibling project `cqrs-example-with-drift-protection` shows drift detection and repair with in-memory databases and an in-process channel. That keeps it small, but it can only simulate the failures that matter. This project applies the same design to PostgreSQL and Kafka, where consumers stop, offsets get skipped and messages end up in a dead-letter topic, and shows that the stores still converge.

## What Changes

- Add a standalone Java project with separate PostgreSQL databases for the write and read sides, connected by a Kafka topic.
- Publish outbox events to Kafka, marking each one published only after Kafka acknowledges it.
- Project events with a Kafka consumer that commits offsets only after the read store is updated, and moves events it cannot process to a dead-letter topic.
- Reconcile the stores in bounded batches rather than loading them fully into memory.
- Add a demo that creates drift through real failures: a stopped consumer, skipped offsets, a dead-lettered event and a manual database edit.
- Add integration tests that run against real PostgreSQL and Kafka containers.

## Capabilities

### New Capabilities
- `product-commands`: Creating, updating and deleting products in the write store, with versioning and atomic recording of change events. Behavior is the same as in the sibling project.
- `event-delivery`: Publishing outbox events to Kafka and consuming them reliably, including outages, retries and dead-lettering.
- `read-model-projection`: Applying change events safely to the read store and querying the result.
- `drift-reconciliation`: Detecting, classifying, repairing and reporting differences between the stores, in batches.
- `demo-runner`: Local infrastructure and a console demo that causes real failures and shows them being corrected.

### Modified Capabilities

None.

## Impact

- **Code**: New Maven project in its own folder. The sibling project is not changed, and neither project depends on the other.
- **Dependencies**: Java 21, Kafka client, PostgreSQL driver, HikariCP, Jackson; JUnit and Testcontainers for tests. No application framework.
- **Systems**: Docker is required for both the demo and the tests. The demo runs two PostgreSQL containers and one Kafka broker, reachable only from the local machine.
- **APIs**: In-process Java API and console output only; no HTTP endpoints.
