package example.cqrs.messaging;

import java.time.Instant;

/** A row of the write store's {@code events} table, which is both the outbox and the permanent ledger. */
public record OutboxEntry(long seq, ProductEvent event, Instant createdAt) {

    public enum Status {
        PENDING,
        /** Acknowledged by Kafka. */
        PUBLISHED,
        /** Can never be published, for example because it is too large. */
        FAILED
    }
}
