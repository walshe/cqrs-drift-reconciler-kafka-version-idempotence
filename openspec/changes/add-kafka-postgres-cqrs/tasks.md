## 1. Project setup

- [x] 1.1 Create `pom.xml` (Java 21, Kafka client, PostgreSQL driver, HikariCP, Jackson, SLF4J backend, JUnit, Testcontainers, exec plugin) and `.gitignore`
- [x] 1.2 Add shared test containers and a smoke test that connects to both databases and to Kafka, confirming the chosen versions work together
- [x] 1.3 Add `docker-compose.yml` with two PostgreSQL services and Kafka, health checks and local-only ports; confirm `docker compose up -d --wait` succeeds
- [x] 1.4 Add `Settings`, `Database` (pooled, with schema creation) and `Topics` (creates missing topics)

## 2. Command side

- [x] 2.1 Copy the commands, `Product`, `ProductCommandHandler` and exceptions from the sibling project
- [x] 2.2 Adapt `WriteStore` to PostgreSQL, including timestamp mapping and the outbox without `attempts`
- [x] 2.3 Test every `product-commands` scenario, including concurrent conflict and rollback when the outbox insert fails

## 3. Read side

- [x] 3.1 Implement `ReadStore` with the atomic upsert and compare-and-set repairs, plus `Projector` and `ProductQueries`
- [x] 3.2 Test every `read-model-projection` scenario, including concurrent delivery

## 4. Event delivery

- [x] 4.1 Implement `ProductEvent` JSON conversion, rejecting malformed input
- [x] 4.2 Implement `OutboxRelay` with acknowledged sends and separate handling of outages and unpublishable events
- [x] 4.3 Test publishing, partitioning, republishing after a crash, a Kafka outage and an unpublishable event
- [x] 4.4 Implement `DeadLetterPublisher` and `ProductEventConsumer` with manual commits, failure classification and clean shutdown
- [x] 4.5 Test redelivery before commit, catching up after a stop, and a read store outage
- [x] 4.6 Test malformed events, repeated failures and an unacknowledged dead-letter record

## 5. Drift reconciliation

- [x] 5.1 Add id-range queries to both stores and implement batched detection, reading the read store first in each range
- [x] 5.2 Implement detect-only and repair modes with per-product failure isolation and reporting
- [x] 5.3 Test classification and repair of all six drift types, the grace period, detect-only mode, the tombstone case and a partial failure
- [x] 5.4 Test several batches, an empty read store, ids on both sides of the signed/unsigned boundary, and changes made during a run
- [x] 5.5 Test the races: a newer event before repair, and a delayed event after repair

## 6. Application and demo

- [x] 6.1 Implement `Application` wiring and `BackgroundWorkers` for the relay and reconciler, with error-safe scheduling and clean shutdown
- [x] 6.2 Test automatic convergence after an event is never projected, and continued runs after an error
- [x] 6.3 Implement `Demo` and `Main`: normal flow, stopped consumer, skipped offsets, dead-lettered update, manual edit, final check and exit status
- [x] 6.4 Test that unresolved drift and missing infrastructure each return a non-zero status

## 7. Documentation and verification

- [x] 7.1 Write `README.md` with run and cleanup commands, Mermaid diagrams, failure handling, differences from the sibling project and known limits
- [x] 7.2 Run `mvn clean verify`, then start the infrastructure and run the demo twice in a row; confirm all tests pass and both runs exit with status 0
