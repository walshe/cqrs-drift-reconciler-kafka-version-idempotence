## ADDED Requirements

### Requirement: Publish outbox events to Kafka
The system SHALL publish pending outbox events to a Kafka topic separately from command handling, using the product id as the record key. It MUST mark an event published only after Kafka acknowledges it. Commands MUST NOT depend on Kafka or the read store being available.

#### Scenario: Successful publish
- **WHEN** the relay runs with a pending event
- **THEN** the topic holds a record keyed by the product id and the event is marked published

#### Scenario: Crash before the event is marked
- **WHEN** Kafka acknowledges an event but the relay stops before marking it published
- **THEN** the event is published again on a later run and the read store is the same as after one delivery

#### Scenario: Several changes to one product
- **WHEN** several events for one product are published
- **THEN** they are all written to the same partition

### Requirement: Survive a Kafka outage
The system SHALL keep events pending while Kafka is unavailable, however long the outage lasts, and publish them once it recovers. An event that can never be published, such as one larger than Kafka accepts, SHALL be marked failed without blocking other events.

#### Scenario: Kafka is unavailable
- **WHEN** commands are handled and the relay runs repeatedly while Kafka is unavailable
- **THEN** the commands succeed, their events remain pending, and the events are published after Kafka recovers

#### Scenario: Event cannot be published
- **WHEN** Kafka permanently rejects one event
- **THEN** that event is marked failed and other pending events are published

### Requirement: Commit offsets after projection
The consumer SHALL commit an event's offset only after the event has been applied to the read store or acknowledged by the dead-letter topic.

#### Scenario: Consumer stops before committing
- **WHEN** the consumer applies an event but stops before committing its offset
- **THEN** the event is delivered again after restart and has no further effect

#### Scenario: Consumer is stopped for a while
- **WHEN** changes are published while the consumer is stopped
- **THEN** they are applied after it restarts, with no command repeated

### Requirement: Wait out a read store outage
When the read store is unavailable, the consumer SHALL pause and retry the same event until the store recovers. It MUST NOT dead-letter events or advance offsets because of the outage.

#### Scenario: Read store is unavailable
- **WHEN** events arrive while the read store is unavailable and it later recovers
- **THEN** every event is applied and the dead-letter topic is empty

### Requirement: Dead-letter events that cannot be processed
The system SHALL send an event to a dead-letter topic if it is malformed, or if applying it fails a configured number of times for a reason other than read store unavailability. The dead-letter record MUST keep the original key and value and include the original topic, partition, offset and error. Processing SHALL then continue with the next event.

#### Scenario: Malformed event
- **WHEN** a record that is not a valid product event is consumed
- **THEN** it is sent to the dead-letter topic and later events are applied

#### Scenario: Repeated processing failure
- **WHEN** applying an event fails on every permitted attempt while the read store is available
- **THEN** it is sent to the dead-letter topic and later events are applied

#### Scenario: Dead-letter topic cannot be written
- **WHEN** the dead-letter record is not acknowledged
- **THEN** the original offset is not committed and the event is processed again
