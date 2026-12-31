# CQRS with drift protection on PostgreSQL and Kafka: idempotence by event id

A small Java example of CQRS with separate PostgreSQL databases for writes and reads, connected by Kafka. It tracks
stock levels. Events describe **changes**, such as "5 received", so each one must be counted exactly once, however
often it is delivered. A reconciler finds events that were never counted and replays them.

Repeated events are recognized by their **event id**. The sibling project
[cqrs-drift-reconciler-kafka-version-idempotence](https://github.com/walshe/cqrs-drift-reconciler-kafka-version-idempotence)
has the same architecture but compares **versions** instead. See [Event id or version?](#event-id-or-version) for when to use which.

## Run it

Requires Java 21+, Maven and Docker.

```bash
docker compose up -d --wait   # start two PostgreSQL databases and Kafka
mvn -q compile exec:java      # run the demo, as often as you like
docker compose down -v        # stop everything and delete the data
```

```bash
mvn clean verify              # run the tests; they start their own containers
```

The services use ports 25432, 25433 and 29092, and accept connections only from this machine. The sibling project uses
other ports, so both can run at the same time.

The demo shows the totals of both stores before and after each step:

| Step | How the demo causes it | Result |
|---|---|---|
| Normal flow | Receives and ships stock | Totals match |
| Everything twice | Moves the consumer back to the start of the topic | Totals do not change |
| Late event | Repairs an event while the consumer is stopped, then restarts it | `MISSED_EVENT`; the late copy is ignored |
| Skipped offsets | Moves the consumer past an event | `MISSED_EVENT` |
| Dead-lettered event | Makes the projection fail for one product | `MISSED_EVENT` |
| Manual edit | Changes a total with SQL | `WRONG_TOTAL` |

Its exit status is 0 if the stores match at the end, 1 if they differ or a step fails, and 2 if a database or Kafka
cannot be reached.

## How it works

```mermaid
flowchart LR
    C([Commands]) --> H[StockCommandHandler]
    H -->|one transaction| W[(Write DB<br/>stock + events)]
    W --> R[OutboxRelay]
    R --> K[[Kafka<br/>stock-movements]]
    K --> E[ProductEventConsumer]
    E -->|one transaction| V[(Read DB<br/>stock_view + processed_events)]
    E -->|cannot be processed| D[[Kafka<br/>stock-movements.dlt]]
    V --> Q[StockQueries]
    Q --> A([Query results])
    W -.->|event ids| X[Reconciler]
    V -.->|event ids| X
    X -.->|replay missed events| V
```

The `events` table is both the outbox and a permanent ledger of all movements. `processed_events` lists the events
that are counted in the read totals.

### Counting each event once

The relay and the consumer deliver **at least once**: a crash at any point causes a repeat, never a loss. The read
store turns that into "counted once" by recording the event id in the same transaction as the change:

```sql
INSERT INTO processed_events (event_id, product_id, delta) VALUES (...)
ON CONFLICT (event_id) DO NOTHING;

-- only if a row was inserted:
INSERT INTO stock_view (product_id, quantity) VALUES (...)
ON CONFLICT (product_id) DO UPDATE SET quantity = stock_view.quantity + excluded.quantity;
```

```mermaid
sequenceDiagram
    participant H as CommandHandler
    participant W as Write DB
    participant O as OutboxRelay
    participant K as Kafka
    participant E as Consumer
    participant V as Read DB

    H->>W: commit stock change + event 7d44
    O->>W: read pending events
    O->>K: send event 7d44
    K-->>O: acknowledged
    O->>W: mark event published
    Note over O,W: Crash before this?<br/>The event is sent again,<br/>with the same id.
    E->>K: poll
    K-->>E: event 7d44
    E->>V: record id 7d44 + change total, in one transaction
    E->>K: commit offset
    Note over E,K: Crash before this?<br/>The event is delivered again.
    K-->>E: event 7d44 again
    E->>V: id 7d44 already recorded, so do nothing
```

- **The id is created with the movement**, in the command handler. If the relay created it, a repeated send would look
  like a new event.
- **Both steps must be one transaction.** With two, a crash between them would lose the change or count it twice.
- **Ids do not fix the order.** Here the order does not matter, because adding and subtracting give the same result in
  any order. A read total can be negative for a moment if a shipment arrives before its receipt.
- **It protects only the read database.** Recording an id and sending an email cannot be one transaction.
- **It does not make commands idempotent.** Sending the same command twice is two movements.
- **The producer's `enable.idempotence` is not enough.** It removes duplicates caused by Kafka's internal retries, but
  not an event that the relay sends again in a later run.

### Event id or version?

| | Event id (this project) | Version (sibling) |
|---|---|---|
| Event contains | A change: "5 received, id 7d44..." | The full state: "price is 39.99, v3" |
| Repeat recognized by | Id already recorded | Version not newer than the row |
| Old event arrives late | Counted, because its change is still needed | Ignored, because newer state replaces it |
| Order of events | Must not matter, or must be guaranteed | Handled by the version |
| Extra storage | One row per event | None |
| Extra work per event | One more insert | None |
| Repair | Replay the missed events | Copy the current state |

**Use event ids** when events are changes that must each count exactly once, or when they have no version to compare,
**and** the order does not matter or is guaranteed.

**Use versions** when an event describes the whole state of one thing. They are cheaper and handle late events. Event
ids alone would be wrong there: a late v2 has an unseen id and would overwrite v3.

### When something fails

| Failure | What happens |
|---|---|
| Kafka is down | Commands still succeed. Events stay `PENDING` until Kafka is back, however long that takes. |
| Kafka can never accept an event | The event is marked `FAILED`; the others continue. The reconciler applies it. |
| Read database is down | The consumer goes back to the same event and waits. Nothing is dead-lettered. |
| Event is malformed | It goes to the dead-letter topic at once. |
| Applying an event fails for another reason | After 3 attempts it goes to the dead-letter topic. Its id is not recorded, so it can be replayed. |
| Dead-letter topic cannot be written | The offset is not committed, so the event is processed again. |
| An event never arrives, for whatever reason | The reconciler replays it from the ledger. |

### Reconciliation

The reconciler first compares the event ids of both stores, then checks each total against its events.

| Type | Meaning | Repair |
|---|---|---|
| `MISSED_EVENT` | In the ledger, not processed, older than the grace period | Replay it |
| `UNKNOWN_EVENT` | Processed, not in the ledger | Remove it and rebuild the total |
| `ALTERED_EVENT` | Processed with another product or quantity | Correct it and rebuild the affected totals |
| `WRONG_TOTAL` | Total differs from the sum of its processed events | Rebuild the total |

**Why replay instead of writing the correct total?** Because the missed event may still be on its way:

```mermaid
flowchart TD
    S([Stock is 12, read total is 7.<br/>Event +5 is still in Kafka]) --> O[Overwrite the total with 12]
    S --> R[Replay event +5 under its original id]
    O --> O2[Kafka delivers +5.<br/>Its id is unknown, so it is added]
    R --> R2[Kafka delivers +5.<br/>Its id is known, so it is ignored]
    O2 --> OX([Total is 17: wrong])
    R2 --> RX([Total is 12: right])
```

- **Read store first:** every processed event comes from a committed movement, so the later ledger query must find it.
  The other order could report false `UNKNOWN_EVENT` drift.
- **Batches:** event ids and totals are read in batches of a fixed size, so memory use does not grow with the stores.
- **Grace period:** an event is reported as missed only once it is older than this, since it may still be on its way.
- **Skipped repairs:** each repair checks the current state again. If the event has arrived since, it is `SKIPPED`.

**Rebuilding a total while events arrive.** The projection records the id first and changes the total second. A rebuild
locks the total first and sums the events second. So a concurrent event is either already in the sum, or waits and is
added afterwards, but never both:

```mermaid
sequenceDiagram
    participant P as Projection
    participant V as Read DB
    participant X as Rebuild

    X->>V: lock the total
    P->>V: record id (not committed yet)
    P->>V: change the total
    Note over P,V: waits for the lock
    X->>V: set the total to the sum of committed events
    X->>V: commit, releasing the lock
    V-->>P: lock granted
    P->>V: add the change to the new total, commit
```

## Where to start reading

1. `Demo`: the story from start to finish
2. `query/ReadStore`: counting an event once, and rebuilding a total
3. `reconcile/Reconciler`: finding and repairing drift
4. `messaging/OutboxRelay`: when an event counts as published
5. `messaging/ProductEventConsumer`: when an offset may be committed

Most other files closely match the sibling project, so the two can be compared file by file. They share no code.

## Known limits

- `processed_events` and `events` grow forever. Deleting old ids is risky: rewinding Kafka past that point, or a
  reconciler that still compares those events, would count them twice. A real system would delete ids only together
  with a snapshot of the totals and a matching cut-off in the ledger.
- If the consumer falls behind by more than the grace period, the reconciler replays events that are still queued.
  That is safe but noisy. Set the grace period above the normal lag; the demo's 300 ms is deliberately short.
- Every run compares all events, so runs get slower as the ledger grows. A real system would usually compare only
  recent events, and all of them occasionally.
- The write store is assumed to be right. The reconciler does not check that `stock` matches the ledger.
- Dead-lettered events are only logged. The reconciler hides their effect, so a real system should alert on them, and
  on drift reports.
- Event ids are random (UUIDv4). Time-ordered ids (UUIDv7) make smaller, faster indexes at scale, but Java 21 cannot
  generate them.
- There is one broker, no encryption and a password in plain text. This is a local example, not a deployment.
