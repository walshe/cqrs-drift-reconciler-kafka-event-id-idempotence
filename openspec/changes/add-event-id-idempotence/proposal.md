## Why

The sibling project `cqrs-example-with-drift-protection-kafka-version-idempotence` ignores repeated events by comparing versions. That works only because its events carry full state. When events are changes, such as "5 received", there is no version to compare and applying one twice gives a wrong total. This project shows the other common answer, remembering the ids of processed events, and what it changes about repairing drift.

## What Changes

- Add a standalone Java project that tracks stock levels, using PostgreSQL and Kafka as the sibling does.
- Give each stock movement a unique event id, created in the same transaction as the movement.
- Apply each event to the read store and record its id in one transaction, so that a repeated event has no effect.
- Reconcile by comparing event ids, and repair by replaying the missing events under their original ids.
- Add a demo of repeated, reordered, skipped and dead-lettered events, including a rewind that delivers every event again.
- Add integration tests against real PostgreSQL and Kafka containers.
- Document when to choose event ids and when to choose versions.

## Capabilities

### New Capabilities
- `stock-commands`: Receiving and shipping stock, with each movement recorded atomically under a unique event id.
- `event-delivery`: Publishing movements to Kafka and consuming them at least once, including outages and dead-lettering.
- `idempotent-projection`: Applying each event id to the read store exactly once, and querying stock levels.
- `drift-reconciliation`: Finding events that were missed, unknown or altered and totals that are wrong, and repairing them.
- `demo-runner`: Local infrastructure and a console demo of the failures and their correction.

### Modified Capabilities

None.

## Impact

- **Code**: New Maven project in its own folder. No code is shared with the sibling projects, and they are not changed.
- **Dependencies**: The same as the sibling: Java 21, Kafka client, PostgreSQL driver, HikariCP, Jackson; JUnit and Testcontainers for tests.
- **Systems**: Docker is required. The demo uses its own ports, so it can run at the same time as the sibling.
- **APIs**: In-process Java API and console output only.
