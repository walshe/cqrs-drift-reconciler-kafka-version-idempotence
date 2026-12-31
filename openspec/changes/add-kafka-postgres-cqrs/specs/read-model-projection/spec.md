## ADDED Requirements

### Requirement: Version-guarded projection
The system SHALL apply an event only when its version is greater than the version held in the read store, or when the read store has no row for that product. The check and the write MUST be atomic. Deletions MUST be retained in the read store as tombstones.

#### Scenario: Duplicate event
- **WHEN** the same event is delivered twice
- **THEN** the read store is the same as after one delivery

#### Scenario: Out-of-order events
- **WHEN** version 3 is delivered before version 2
- **THEN** the read store holds version 3 after both deliveries

#### Scenario: Late event after deletion
- **WHEN** an event older than an applied deletion is delivered
- **THEN** the product remains deleted

#### Scenario: Concurrent delivery
- **WHEN** different versions of one product are applied concurrently
- **THEN** the read store holds the highest version

### Requirement: Query products
The system SHALL answer queries for one product by id and for all products using only the read store. Queries MUST NOT return deleted products.

#### Scenario: Eventual visibility
- **WHEN** a command has succeeded but its event has not been projected
- **THEN** queries return the previous state, and return the new state after projection

#### Scenario: Deleted product
- **WHEN** a product whose deletion has been projected is queried by id or listed
- **THEN** it is not returned
