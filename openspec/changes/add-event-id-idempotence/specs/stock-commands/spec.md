## ADDED Requirements

### Requirement: Receive stock
The system SHALL increase a product's stock by a received quantity, and start tracking the product if it is new. It MUST reject a quantity that is not positive.

#### Scenario: New product
- **WHEN** 10 units are received for a product with no stock record
- **THEN** the write store holds a quantity of 10

#### Scenario: Known product
- **WHEN** 5 units are received for a product with 10 in stock
- **THEN** the write store holds a quantity of 15

#### Scenario: Invalid quantity
- **WHEN** a command has a quantity of zero or less
- **THEN** it is rejected and nothing is stored

### Requirement: Ship stock
The system SHALL decrease a product's stock by a shipped quantity. It MUST reject a shipment that exceeds the stock, including when shipments are handled concurrently.

#### Scenario: Enough stock
- **WHEN** 3 units are shipped from a stock of 10
- **THEN** the write store holds a quantity of 7

#### Scenario: Not enough stock
- **WHEN** a shipment exceeds the stock or targets an unknown product
- **THEN** it is rejected and no event is stored

#### Scenario: Concurrent shipments
- **WHEN** two shipments of 6 are handled concurrently with 10 in stock
- **THEN** one succeeds, the other is rejected, and one event is stored

### Requirement: Record each movement as one event
The system SHALL store one event for each successful command, in the same transaction as the stock change. The event MUST carry the product id, the change in quantity and a unique event id, which MUST NOT change when the event is published again.

#### Scenario: Successful command
- **WHEN** 3 units are shipped
- **THEN** one pending event with a change of -3 and its own event id is stored

#### Scenario: Two identical commands
- **WHEN** the same quantity is received twice for one product
- **THEN** two events with different ids are stored

#### Scenario: Event cannot be stored
- **WHEN** storing the event fails
- **THEN** the stock change is rolled back
