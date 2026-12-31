## ADDED Requirements

### Requirement: Publish events at least once
The system SHALL publish pending events to Kafka separately from command handling, keyed by product id, and mark an event published only after Kafka acknowledges it. Commands MUST NOT depend on Kafka or the read store being available.

#### Scenario: Successful publish
- **WHEN** the relay runs with a pending event
- **THEN** the topic holds the event with its event id and the event is marked published

#### Scenario: Crash before the event is marked
- **WHEN** Kafka acknowledges an event but the relay stops before marking it published
- **THEN** a later run publishes it again with the same event id, and the read total counts it once

### Requirement: Survive a Kafka outage
The system SHALL keep events pending while Kafka is unavailable and publish them once it recovers. An event that Kafka permanently rejects SHALL be marked failed without blocking others.

#### Scenario: Kafka is unavailable
- **WHEN** commands are handled and the relay runs repeatedly while Kafka is unavailable
- **THEN** the commands succeed, and their events are published after Kafka recovers

#### Scenario: Event cannot be published
- **WHEN** Kafka permanently rejects one event
- **THEN** that event is marked failed and other pending events are published

### Requirement: Commit offsets after projection
The consumer SHALL commit an event's offset only after the event has been applied to the read store or acknowledged by the dead-letter topic.

#### Scenario: Consumer stops before committing
- **WHEN** the consumer applies an event but stops before committing its offset
- **THEN** the event is delivered again after restart and the total does not change

### Requirement: Wait out a read store outage
When the read store is unavailable, the consumer SHALL retry the same event until it recovers. It MUST NOT dead-letter events or advance offsets because of the outage.

#### Scenario: Read store is unavailable
- **WHEN** events arrive while the read store is unavailable and it later recovers
- **THEN** every event is applied once and the dead-letter topic is empty

### Requirement: Dead-letter events that cannot be processed
The system SHALL send an event to a dead-letter topic if it is malformed, or if applying it fails a configured number of times while the read store is available. The record MUST keep the original key and value and include the original topic, partition, offset and error. Processing SHALL then continue.

#### Scenario: Malformed event
- **WHEN** a record without a valid event id, product id or change is consumed
- **THEN** it is sent to the dead-letter topic and later events are applied

#### Scenario: Repeated processing failure
- **WHEN** applying an event fails on every permitted attempt
- **THEN** it is sent to the dead-letter topic, its id is not recorded as processed, and later events are applied

#### Scenario: Dead-letter topic cannot be written
- **WHEN** the dead-letter record is not acknowledged
- **THEN** the original offset is not committed and the event is processed again
