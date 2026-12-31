## ADDED Requirements

### Requirement: Apply each event id once
The system SHALL add an event's change to the read total only if its event id has not been processed. Recording the id and changing the total MUST be atomic.

#### Scenario: Same event twice
- **WHEN** an event with a change of 5 is delivered twice
- **THEN** the total increases by 5

#### Scenario: Different events with equal contents
- **WHEN** two events with different ids and the same change of 5 are delivered
- **THEN** the total increases by 10

#### Scenario: Same event concurrently
- **WHEN** several copies of one event are applied at the same time
- **THEN** its change is counted once

#### Scenario: Changing the total fails
- **WHEN** the id is recorded but changing the total fails
- **THEN** neither is stored, and a later delivery applies the event

#### Scenario: Whole topic delivered again
- **WHEN** the consumer's offsets are moved back to the start of the topic
- **THEN** every total is the same as before once the consumer has caught up

### Requirement: Accept events in any order
The system SHALL reach the same total whatever order events arrive in, including when a total is temporarily negative.

#### Scenario: Shipment arrives first
- **WHEN** a shipment of 3 is projected before the receipt of 10 it relied on
- **THEN** the total is 7 after both

### Requirement: Query stock levels
The system SHALL answer queries for one product and for all products using only the read store.

#### Scenario: Eventual visibility
- **WHEN** a command has succeeded but its event has not been projected
- **THEN** queries return the previous total, and return the new total after projection
