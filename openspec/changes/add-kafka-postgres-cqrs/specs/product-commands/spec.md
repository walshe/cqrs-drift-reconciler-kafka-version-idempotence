## ADDED Requirements

### Requirement: Create product
The system SHALL create a product with a unique id, name, price and quantity in the write store at version 1. It MUST reject a blank name, a negative price, a negative quantity, or an id that has ever been used, including by a deleted product.

#### Scenario: Valid product
- **WHEN** a create command with valid values is handled
- **THEN** the write store contains the product at version 1

#### Scenario: Invalid product
- **WHEN** a create command has a blank name, negative price or negative quantity
- **THEN** the command is rejected and neither a product nor an event is stored

#### Scenario: Id of a deleted product
- **WHEN** a create command uses the id of a deleted product
- **THEN** the command is rejected

### Requirement: Update product
The system SHALL update the name, price and quantity of an existing product and increase its version by exactly 1. It MUST apply the same value validation as creation and reject updates to unknown or deleted products.

#### Scenario: Existing product
- **WHEN** an update command is handled for a product at version 1
- **THEN** the write store contains the new values at version 2

#### Scenario: Unknown or deleted product
- **WHEN** an update command targets an unknown or deleted product
- **THEN** the command is rejected and no event is stored

### Requirement: Delete product
The system SHALL delete a product by marking it deleted and increasing its version by exactly 1, retaining the row as a tombstone. It MUST reject deletion of unknown or already deleted products.

#### Scenario: Existing product
- **WHEN** a delete command is handled for a product at version 2
- **THEN** the write store retains the product marked deleted at version 3

#### Scenario: Already deleted product
- **WHEN** a delete command targets a deleted product
- **THEN** the command is rejected and no event is stored

### Requirement: Concurrent changes are not lost
The system MUST NOT let two concurrent commands produce the same version of a product. A command that loses the race SHALL fail with a conflict error.

#### Scenario: Two commands load the same version
- **WHEN** two commands both load a product at version 1 and both attempt to save
- **THEN** one succeeds at version 2 and the other fails with a conflict and stores no event

### Requirement: Change events are recorded atomically
The system SHALL store one event in the outbox for each successful command, in the same transaction as the product change. The event MUST carry the product id, the new version, the deleted flag and the complete product state.

#### Scenario: Successful command
- **WHEN** a command succeeds
- **THEN** the outbox contains one pending event with the resulting version and state

#### Scenario: Event cannot be stored
- **WHEN** storing the outbox event fails
- **THEN** the product change is rolled back
