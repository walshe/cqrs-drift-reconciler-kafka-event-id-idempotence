## Context

This project keeps the architecture of `cqrs-example-with-drift-protection-kafka-version-idempotence`: an outbox, a polling relay, a Kafka consumer with manual commits, a dead-letter topic and a reconciler. This document covers what differs. See `proposal.md` for motivation and `specs/` for required behavior.

Delivery is at least once, so the consumer must tolerate repeats. The sibling compares versions, which requires full-state events. Here events are changes.

| | Versions (sibling) | Event ids (this project) |
|---|---|---|
| Event | "price is 39.99, v3" | "5 received, id 7d44..." |
| Repeat detected by | Version not newer than the row | Id already recorded |
| Old event arriving late | Ignored, because newer state replaces it | Applied, because its change still counts |
| Order | Handled by the version | Must not matter, or must be guaranteed |
| Extra storage | None | One row per event |
| Repair | Copy the current state | Replay the missing events |

## Goals / Non-Goals

**Goals:**
- Show a case where event ids are the right choice, not merely a possible one.
- Make "record the id" and "apply the change" one atomic step.
- Show how a repair stays safe when the original event arrives later.
- Stay close to the sibling, so the two can be compared file by file.

**Non-Goals:**
- Kafka exactly-once transactions. They do not cover a PostgreSQL read store.
- Idempotent commands. Sending the same command twice is two movements.
- Cleaning up processed ids or the event ledger (see Risks).
- Events that must be applied in order.
- Everything the sibling excludes, such as Spring, Debezium and an HTTP API.

## Decisions

### 1. Domain: stock movements
A movement adds or removes a quantity. The write store rejects a shipment larger than the stock. The result of applying a set of movements does not depend on their order, so event ids alone are enough.

The read total can be briefly negative if a shipment is projected before the receipt it relied on. The read store therefore has no check against negative values.

### 2. The event id is created with the movement
The command handler generates a random UUID, and it is stored in the same transaction as the change. Creating it in the relay would give a repeated send a new id and defeat the purpose.

*Alternative:* UUIDv7 ids are ordered by time and index better at scale. Java 21 cannot generate them, so this is left as a note.

### 3. Schema

```
write DB   stock             product_id PK, quantity
           events            event_id PK, seq, product_id, delta, created_at, status
read DB    stock_view        product_id PK, quantity
           processed_events  event_id PK, product_id, delta
```

`events` is both the outbox and the permanent ledger used for repair. `processed_events` keeps the delta, so a total can be rebuilt from the read store alone.

### 4. Projection in one transaction

```sql
INSERT INTO processed_events (...) VALUES (...) ON CONFLICT (event_id) DO NOTHING;
-- only if a row was inserted:
INSERT INTO stock_view (...) VALUES (...)
ON CONFLICT (product_id) DO UPDATE SET quantity = stock_view.quantity + excluded.quantity;
```

If two copies are applied at once, the second insert waits for the first transaction and then finds the id. With separate transactions, a crash between them would either lose the change or apply it twice.

### 5. Repair by replay, not by overwriting
Setting the total to the correct value looks simpler but is wrong here. The missing event may still be in Kafka, and would then be added on top. Instead, the reconciler applies the missing event through the same projection, under its original id. If Kafka delivers it later, it is an ordinary duplicate.

### 6. Reconciliation
The reconciler walks the event ids of both stores in bounded ranges, as the sibling walks product ids. It reads the read store first, so a processed event is always found in the ledger.

| Type | Meaning | Repair |
|---|---|---|
| `MISSED_EVENT` | In the ledger, not processed, older than the grace period | Replay it |
| `UNKNOWN_EVENT` | Processed, not in the ledger | Remove it and rebuild the total |
| `ALTERED_EVENT` | Recorded with another product or delta | Correct it and rebuild the affected totals |
| `WRONG_TOTAL` | Total differs from the sum of the processed events | Rebuild the total |

`WRONG_TOTAL` is checked after the events, with one query per batch of products inside the read store, so that total and sum come from one snapshot.

### 7. Rebuilding a total next to the projection
A rebuild creates the `stock_view` row if it is missing, locks it, then sets it to the sum of the processed events. The projection records the id first and changes the row second. So a concurrent event is either included in the sum or added after the rebuild commits, never both.

If the product has no processed events left, the row is deleted instead of set to 0. Otherwise, removing an unknown event could leave behind a product that the write store never held.

If two products are affected, their rows are locked in id order to avoid a deadlock.

### 8. Infrastructure
The same images as the sibling, `postgres:18.7` and `apache/kafka:4.4.0`, on ports 25432, 25433 and 29092 and under a different Compose project name. Relay, consumer, outage handling and dead-lettering are copied from the sibling and adapted.

### 9. Demo
1. Normal flow: receive and ship.
2. Repeat: move the consumer's offsets back to the start, so that every event is delivered again. The totals stay the same.
3. Late event: stop the consumer, repair by replay, then restart it. The late copy is ignored.
4. Skipped offsets: an event is lost and then replayed.
5. Dead-lettered event: replayed by the reconciler once the fault is gone.
6. Manual edit of a total, corrected by the background workers.

## Risks / Trade-offs

- **[`processed_events` grows forever]** → Accepted here and documented. Deleting old ids means that rewinding Kafka past that point, or a reconciler run that still compares those events, would apply them twice. A real system would delete ids only together with a snapshot of the totals and a matching cut-off in the ledger.
- **[Every event costs an extra insert]** → This is the price of the approach, and the README says so.
- **[Ids do not protect against reordering]** → The domain is chosen so that order does not matter. The README names this as the main condition.
- **[A side effect outside the read database is not protected]** → Recording an id and sending an email cannot be one transaction. The README mentions it.
- **[Much code is copied from the sibling]** → Deliberate, as in the other projects: each can be read on its own.
