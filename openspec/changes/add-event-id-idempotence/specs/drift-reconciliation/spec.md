## ADDED Requirements

### Requirement: Detect and classify drift
The system SHALL compare the events of the write store with those processed by the read store, and each read total with its processed events. It SHALL classify each discrepancy as one of:

- `MISSED_EVENT`: the write store has the event and the read store has not processed it
- `UNKNOWN_EVENT`: the read store has processed an event the write store has never held
- `ALTERED_EVENT`: both have the event, but with a different product or change
- `WRONG_TOTAL`: a read total differs from the sum of its processed events

#### Scenario: Each type
- **WHEN** drift of each type is present
- **THEN** each is reported once with its type

#### Scenario: Stores agree
- **WHEN** every event has been processed and every total is correct
- **THEN** no drift is reported

### Requirement: Tolerate normal propagation delay
The system SHALL NOT report `MISSED_EVENT` for an event younger than a configured grace period.

#### Scenario: Recent and overdue event
- **WHEN** an event has not been processed
- **THEN** it is reported only once the grace period has elapsed

### Requirement: Compare in bounded batches
The system SHALL compare in batches of a configured size, so that the rows held for comparison do not grow with the size of the stores. Batching MUST NOT cause an event to be missed or falsely reported.

#### Scenario: Several batches
- **WHEN** there are more events than fit in one batch, with drift in the first, a middle and the last batch
- **THEN** every event is compared once and all of the drift is reported

#### Scenario: Read store is empty
- **WHEN** the read store has been emptied and repair runs
- **THEN** every event is replayed and every total matches the write store

#### Scenario: Changes during a run
- **WHEN** movements are stored and projected while reconciliation runs
- **THEN** no `UNKNOWN_EVENT` or `WRONG_TOTAL` is reported for them

### Requirement: Repair without counting an event twice
In repair mode, the system SHALL process missed events under their original ids, and rebuild the affected totals for the other types. The write store MUST NOT be modified.

#### Scenario: Every type of drift
- **WHEN** repair runs with each type present and no concurrent changes
- **THEN** every total matches the write store and a second run reports no drift

#### Scenario: Missed event arrives after repair
- **WHEN** a missed event is repaired and Kafka then delivers it
- **THEN** the total does not change

#### Scenario: Missed event arrives before repair
- **WHEN** an event is detected as missed and is projected before its repair
- **THEN** the repair is reported as skipped and the event is counted once

#### Scenario: Event projected during a rebuild
- **WHEN** an event is projected while the total of its product is being rebuilt
- **THEN** the event is counted once

### Requirement: Report each run
Each run SHALL return the number of events compared and, for each discrepancy, its type, the event or product id, and an outcome of `DETECTED`, `REPAIRED`, `SKIPPED` or `FAILED`. A detect-only mode SHALL change neither store. One failed repair MUST NOT stop the others.

#### Scenario: Detect only
- **WHEN** reconciliation runs in detect-only mode with drift present
- **THEN** the drift is reported and both stores are unchanged

#### Scenario: One repair fails
- **WHEN** one of two repairs throws an error
- **THEN** the report lists one as `FAILED` and the other as `REPAIRED`

### Requirement: Scheduled reconciliation
The system SHALL run the reconciler periodically in the background. An error in one run MUST NOT prevent later runs.

#### Scenario: Automatic correction
- **WHEN** background processing is running and an event is never projected
- **THEN** the read total becomes correct without manual action

#### Scenario: Run throws an error
- **WHEN** a scheduled run fails
- **THEN** later runs still execute
