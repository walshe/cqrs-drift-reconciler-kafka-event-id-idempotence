package example.cqrs.command;

import example.cqrs.Database;
import example.cqrs.IdRange;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.ProductEvent;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

/** The source of truth: stock levels, plus the ledger of movements that led to them. */
public class WriteStore {

    private final Database database;

    public WriteStore(Database database) {
        this.database = database;
    }

    /** Changes the stock and stores the event in one transaction. */
    public void record(ProductEvent event, Instant createdAt) {
        database.inTransaction(connection -> {
            if (event.delta() > 0) {
                increaseStock(connection, event.productId(), event.delta());
            } else {
                decreaseStock(connection, event.productId(), -(long) event.delta());
            }
            try (var insert = connection.prepareStatement(
                    "INSERT INTO events (event_id, product_id, delta, created_at) VALUES (?, ?, ?, ?)")) {
                insert.setObject(1, event.eventId());
                insert.setObject(2, event.productId());
                insert.setInt(3, event.delta());
                insert.setObject(4, toTimestamp(createdAt));
                return insert.executeUpdate();
            }
        });
    }

    private static void increaseStock(Connection connection, UUID productId, long quantity) throws SQLException {
        try (var upsert = connection.prepareStatement("""
                INSERT INTO stock (product_id, quantity) VALUES (?, ?)
                ON CONFLICT (product_id) DO UPDATE SET quantity = stock.quantity + excluded.quantity""")) {
            upsert.setObject(1, productId);
            upsert.setLong(2, quantity);
            upsert.executeUpdate();
        }
    }

    /** PostgreSQL checks the quantity while holding the row lock, so concurrent shipments cannot oversell. */
    private static void decreaseStock(Connection connection, UUID productId, long quantity) throws SQLException {
        try (var update = connection.prepareStatement(
                "UPDATE stock SET quantity = quantity - ? WHERE product_id = ? AND quantity >= ?")) {
            update.setLong(1, quantity);
            update.setObject(2, productId);
            update.setLong(3, quantity);
            if (update.executeUpdate() == 0) {
                throw new CommandRejectedException("There are not " + quantity + " units of product "
                        + productId + " in stock");
            }
        }
    }

    /** The quantity in stock, or empty if the product has never been received. */
    public OptionalLong quantity(UUID productId) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT quantity FROM stock WHERE product_id = ?")) {
                select.setObject(1, productId);
                try (var rows = select.executeQuery()) {
                    return rows.next() ? OptionalLong.of(rows.getLong(1)) : OptionalLong.empty();
                }
            }
        });
    }

    public Optional<OutboxEntry> findEvent(UUID eventId) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM events WHERE event_id = ?")) {
                select.setObject(1, eventId);
                return toEntries(select).stream().findFirst();
            }
        });
    }

    /** Events in the range, whatever their status. */
    public List<OutboxEntry> findEvents(IdRange range) {
        return database.inTransaction(connection -> {
            try (var select = range.prepare(connection, "SELECT * FROM events", "ORDER BY event_id")) {
                return toEntries(select);
            }
        });
    }

    /** The {@code n}-th event id after the given one, or after the start if null. */
    public Optional<UUID> nthEventIdAfter(UUID after, int n) {
        return database.inTransaction(connection -> IdRange.nthIdAfter(connection, "events", after, n));
    }

    /**
     * The oldest events still to be published. Selecting by status, not by position, also finds an
     * event whose transaction committed after that of a later one.
     */
    public List<OutboxEntry> pendingEvents(int limit) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement(
                    "SELECT * FROM events WHERE status = 'PENDING' ORDER BY seq LIMIT ?")) {
                select.setInt(1, limit);
                return toEntries(select);
            }
        });
    }

    public void markEvent(long seq, OutboxEntry.Status status) {
        database.inTransaction(connection -> {
            try (var update = connection.prepareStatement("UPDATE events SET status = ? WHERE seq = ?")) {
                update.setString(1, status.name());
                update.setLong(2, seq);
                return update.executeUpdate();
            }
        });
    }

    /** PostgreSQL keeps microseconds and would round finer values, possibly into the future. */
    private static OffsetDateTime toTimestamp(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);
    }

    private static List<OutboxEntry> toEntries(PreparedStatement select) throws SQLException {
        try (var rows = select.executeQuery()) {
            List<OutboxEntry> entries = new ArrayList<>();
            while (rows.next()) {
                var event = new ProductEvent(rows.getObject("event_id", UUID.class),
                        rows.getObject("product_id", UUID.class), rows.getInt("delta"));
                entries.add(new OutboxEntry(rows.getLong("seq"), event,
                        rows.getObject("created_at", OffsetDateTime.class).toInstant()));
            }
            return entries;
        }
    }
}
