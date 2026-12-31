## 1. Project setup

- [x] 1.1 Create `pom.xml`, `docker-compose.yml` (ports 25432, 25433 and 29092, own project name), `Settings`, `Database` and `Topics`, adapted from the sibling project
- [x] 1.2 Add the shared test containers and a smoke test; confirm `docker compose up -d --wait` succeeds while the sibling's services are running

## 2. Command side

- [x] 2.1 Implement the receive and ship commands, the handler and `WriteStore`, creating the event id in the same transaction as the change
- [x] 2.2 Test every `stock-commands` scenario, including concurrent shipments and rollback

## 3. Read side

- [x] 3.1 Implement `ReadStore` with the atomic record-and-apply step, plus `Projector` and queries
- [x] 3.2 Test repeats, equal contents under different ids, concurrent copies, any order, and rollback when changing the total fails

## 4. Event delivery

- [x] 4.1 Adapt event JSON, `OutboxRelay`, `ProductEventConsumer` and `DeadLetterPublisher` from the sibling project
- [x] 4.2 Test publishing, a crash before marking, a Kafka outage and an unpublishable event
- [x] 4.3 Test redelivery before commit, a rewind to the start of the topic, a read store outage and all dead-letter scenarios

## 5. Drift reconciliation

- [x] 5.1 Implement batched comparison of event ids and detection of wrong totals
- [x] 5.2 Implement repair by replay and the locked rebuild of totals, with failure isolation and reporting
- [x] 5.3 Test all four types, the grace period, detect-only mode, a partial failure, several batches, an empty read store and changes during a run
- [x] 5.4 Test the races: a missed event arriving before and after its repair, and an event projected during a rebuild

## 6. Application and demo

- [x] 6.1 Implement `Application` wiring and `BackgroundWorkers`, and test automatic correction and continued runs after an error
- [x] 6.2 Implement `Demo` and `Main` with the six steps, final check and exit status
- [x] 6.3 Test a repeated demo run, unresolved drift and missing infrastructure

## 7. Documentation and verification

- [x] 7.1 Write `README.md` with run commands, Mermaid diagrams, a comparison of event ids and versions, and known limits; render the diagrams to check them
- [x] 7.2 Run `mvn clean verify`, then the demo twice in a row; confirm all tests pass and both runs exit with status 0
