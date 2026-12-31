## ADDED Requirements

### Requirement: Local infrastructure
The project SHALL provide a single documented command that starts everything the demo needs and waits until it is ready. Services MUST be reachable only from the local machine.

#### Scenario: Start the infrastructure
- **WHEN** the documented start command completes successfully
- **THEN** both databases and Kafka accept connections from the demo

#### Scenario: Infrastructure is not running
- **WHEN** the demo is started without the infrastructure
- **THEN** it exits with a non-zero status and a message explaining how to start it

### Requirement: Scripted demo
The application SHALL run a console demo from a single documented command. It MUST show normal propagation and each failure below, with the state of both stores before and after correction:

- a change made while the consumer is stopped, repaired before the consumer returns, whose late event then has no effect
- a deletion lost because the consumer's offsets were moved past it
- an update that ends up in the dead-letter topic
- a read row edited directly in the database

#### Scenario: Successful run
- **WHEN** the documented command is run
- **THEN** the demo shows each failure being detected and repaired, confirms that the stores match, and exits with status 0

#### Scenario: Repeated run
- **WHEN** the demo is run again without resetting the infrastructure
- **THEN** it completes successfully

#### Scenario: Stores do not converge
- **WHEN** the stores still differ at the end of the demo
- **THEN** the application reports the remaining drift and exits with a non-zero status
