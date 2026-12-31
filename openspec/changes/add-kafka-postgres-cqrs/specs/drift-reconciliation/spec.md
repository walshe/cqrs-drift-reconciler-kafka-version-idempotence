## ADDED Requirements

### Requirement: Detect and classify drift
The system SHALL compare every product in the write store and read store, including tombstones, and classify each discrepancy as exactly one of:

- `MISSED_INSERT`: the write store has the product and the read store has no row
- `MISSED_UPDATE`: the read version is lower and the write-side product is live
- `MISSED_DELETE`: the read version is lower and the write-side product is deleted
- `CORRUPTED`: the versions match but the contents differ
- `AHEAD`: the read version is higher than the write version
- `PHANTOM`: the read store has a row and the write store has none

#### Scenario: Lost insert
- **WHEN** a creation event is marked published but never projected
- **THEN** reconciliation reports `MISSED_INSERT`

#### Scenario: Lost update
- **WHEN** an update event is marked published but never projected
- **THEN** reconciliation reports `MISSED_UPDATE`

#### Scenario: Lost delete
- **WHEN** a deletion event is marked published but never projected
- **THEN** reconciliation reports `MISSED_DELETE`

#### Scenario: Read store altered directly
- **WHEN** a read row is altered without changing its version, given a version above the write version, or added for an unknown product
- **THEN** reconciliation reports `CORRUPTED`, `AHEAD` or `PHANTOM` respectively

#### Scenario: Stores agree
- **WHEN** both stores hold the same products, versions and contents
- **THEN** reconciliation reports no drift

### Requirement: Compare in bounded batches
The system SHALL compare the stores in batches of a configured size, so that the rows held for comparison do not grow with the size of the stores. Batching MUST NOT cause a product to be missed or falsely reported as `AHEAD` or `PHANTOM`.

#### Scenario: Several batches
- **WHEN** the stores hold more products than fit in one batch, with drift in the first, a middle and the last batch
- **THEN** every product is compared once and all of the drift is reported

#### Scenario: One store is empty
- **WHEN** the read store is empty and the write store holds several batches of products
- **THEN** every product is reported as `MISSED_INSERT`, and repair restores them all

#### Scenario: Changes during a run
- **WHEN** products are created, updated and projected while reconciliation runs
- **THEN** no `AHEAD` or `PHANTOM` drift is reported

### Requirement: Tolerate normal propagation delay
The system SHALL NOT report `MISSED_INSERT`, `MISSED_UPDATE` or `MISSED_DELETE` for a product whose latest write is younger than a configured grace period.

#### Scenario: Recent change
- **WHEN** a change has not been projected and is younger than the grace period
- **THEN** reconciliation reports no drift for it

#### Scenario: Overdue change
- **WHEN** the same change remains unprojected once the grace period has elapsed
- **THEN** reconciliation reports it as drift

### Requirement: Repair drift from the write store
In repair mode, the system SHALL make each drifted read row match the current write-store state, and remove rows the write store has never held. The write store MUST NOT be modified by reconciliation.

#### Scenario: Every kind of drift
- **WHEN** repair runs with each drift type present and no concurrent changes
- **THEN** every read row matches the write store and an immediate second run reports no drift

#### Scenario: Missed insert of a product since deleted
- **WHEN** none of a deleted product's events reached the read store and repair runs
- **THEN** the read store holds its tombstone and queries do not return the product

### Requirement: Repair is safe alongside projection
A repair MUST take effect only if the read row is still in the version state observed during detection. Otherwise it SHALL be reported as skipped and left for a later run.

#### Scenario: Newer event arrives before repair
- **WHEN** drift is observed at read version 1 and the projection applies version 3 before the repair is written
- **THEN** version 3 is preserved and the repair is reported as skipped

#### Scenario: Delayed event arrives after repair
- **WHEN** a repair restores version 3 and the delayed event for version 2 is then delivered
- **THEN** the read store still holds version 3

### Requirement: Detect-only mode
The system SHALL support a mode that reports drift without changing either store.

#### Scenario: Detect only
- **WHEN** reconciliation runs in detect-only mode with drift present
- **THEN** the drift is reported and both stores are unchanged

### Requirement: Reconciliation report
Each run SHALL return a report containing the number of products compared and, for each discrepancy, the product id, drift type, read and write versions where present, and outcome: `DETECTED`, `REPAIRED`, `SKIPPED` or `FAILED`. Failure to repair one product MUST NOT stop the remaining repairs.

#### Scenario: One repair fails
- **WHEN** one of two repairs throws an error
- **THEN** the report lists one as `FAILED` and the other as `REPAIRED`

### Requirement: Scheduled reconciliation
The system SHALL run the reconciler periodically in the background, independently of the relay and consumer. An error in one run MUST NOT prevent later runs.

#### Scenario: Automatic correction
- **WHEN** background processing is running and an event is never projected
- **THEN** the read store converges with the write store without manual action

#### Scenario: Run throws an error
- **WHEN** a scheduled run fails because the read store is temporarily unavailable
- **THEN** later runs still execute
