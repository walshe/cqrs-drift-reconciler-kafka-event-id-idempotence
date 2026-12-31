package example.cqrs.query;

import example.cqrs.Database;
import example.cqrs.IdRange;
import example.cqrs.messaging.ProductEvent;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Stream;

/**
 * The eventually consistent store: one total per product, and the events counted in it.
 *
 * <p>Every write touches {@code processed_events} first and locks the {@code stock_view} row second. This
 * common order prevents deadlocks, and lets projection and repair run at the same time.
 */
public class ReadStore {

    private final Database database;

    public ReadStore(Database database) {
        this.database = database;
    }

    public Optional<StockView> find(UUID productId) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM stock_view WHERE product_id = ?")) {
                select.setObject(1, productId);
                return toViews(select).stream().findFirst();
            }
        });
    }

    public List<StockView> findAll() {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM stock_view ORDER BY product_id")) {
                return toViews(select);
            }
        });
    }

    /** Processed events in the range. */
    public List<ProductEvent> findEvents(IdRange range) {
        return database.inTransaction(connection -> {
            try (var select = range.prepare(connection, "SELECT * FROM processed_events", "ORDER BY event_id");
                 var rows = select.executeQuery()) {
                List<ProductEvent> events = new ArrayList<>();
                while (rows.next()) {
                    events.add(new ProductEvent(rows.getObject("event_id", UUID.class),
                            rows.getObject("product_id", UUID.class), rows.getInt("delta")));
                }
                return events;
            }
        });
    }

    /** The {@code n}-th processed event id after the given one, or after the start if null. */
    public Optional<UUID> nthEventIdAfter(UUID after, int n) {
        return database.inTransaction(connection -> IdRange.nthIdAfter(connection, "processed_events", after, n));
    }

    /**
     * Projection, and repair of a missed event: counts the event unless its id has been processed before.
     * Both steps are one transaction. Otherwise a crash between them would lose the change or repeat it.
     *
     * @return false if the event had already been processed
     */
    public boolean apply(ProductEvent event) {
        return database.inTransaction(connection -> {
            if (!recordId(connection, event)) {
                return false;
            }
            addToTotal(connection, event);
            return true;
        });
    }

    /** If another transaction is recording the same id, this waits for its outcome. */
    private static boolean recordId(Connection connection, ProductEvent event) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO processed_events (event_id, product_id, delta) VALUES (?, ?, ?)
                ON CONFLICT (event_id) DO NOTHING""")) {
            insert.setObject(1, event.eventId());
            insert.setObject(2, event.productId());
            insert.setInt(3, event.delta());
            return insert.executeUpdate() == 1;
        }
    }

    /** Overridable so that tests can pause here, between the two steps. */
    protected void addToTotal(Connection connection, ProductEvent event) throws SQLException {
        try (var upsert = connection.prepareStatement("""
                INSERT INTO stock_view (product_id, quantity) VALUES (?, ?)
                ON CONFLICT (product_id) DO UPDATE SET quantity = stock_view.quantity + excluded.quantity""")) {
            upsert.setObject(1, event.productId());
            upsert.setLong(2, event.delta());
            upsert.executeUpdate();
        }
    }

    /** Repair of an event recorded with the wrong contents. Returns false if there was nothing to correct. */
    public boolean correctEvent(ProductEvent truth) {
        return database.inTransaction(connection -> {
            UUID recordedProduct;
            try (var select = connection.prepareStatement("""
                    SELECT product_id FROM processed_events
                    WHERE event_id = ? AND (product_id, delta) IS DISTINCT FROM (?, ?) FOR UPDATE""")) {
                select.setObject(1, truth.eventId());
                select.setObject(2, truth.productId());
                select.setInt(3, truth.delta());
                try (var rows = select.executeQuery()) {
                    if (!rows.next()) {
                        return false;
                    }
                    recordedProduct = rows.getObject(1, UUID.class);
                }
            }
            try (var update = connection.prepareStatement(
                    "UPDATE processed_events SET product_id = ?, delta = ? WHERE event_id = ?")) {
                update.setObject(1, truth.productId());
                update.setInt(2, truth.delta());
                update.setObject(3, truth.eventId());
                update.executeUpdate();
            }
            // Always in the same order, so that two repairs cannot each wait for the other's row.
            for (UUID productId : Stream.of(recordedProduct, truth.productId()).distinct().sorted().toList()) {
                rebuild(connection, productId);
            }
            return true;
        });
    }

    /** Repair of an event that should not exist. Returns false if it is no longer there. */
    public boolean removeEvent(UUID eventId) {
        return database.inTransaction(connection -> {
            try (var delete = connection.prepareStatement(
                    "DELETE FROM processed_events WHERE event_id = ? RETURNING product_id")) {
                delete.setObject(1, eventId);
                try (var rows = delete.executeQuery()) {
                    if (!rows.next()) {
                        return false;
                    }
                    rebuild(connection, rows.getObject(1, UUID.class));
                    return true;
                }
            }
        });
    }

    /** Repair of a wrong total. Returns false if it was already right. */
    public boolean rebuildTotal(UUID productId) {
        return database.inTransaction(connection -> rebuild(connection, productId));
    }

    /**
     * Sets a total to the sum of its processed events. Locking the row and summing must be two statements:
     * the second one then sees everything committed before the lock was granted. A projection that is still
     * open is not in the sum, and adds its change to the new total once this transaction has committed.
     */
    private boolean rebuild(Connection connection, UUID productId) throws SQLException {
        boolean created = lockTotal(connection, productId);
        boolean changed;
        try (var update = connection.prepareStatement("""
                UPDATE stock_view SET quantity = events.total
                FROM (SELECT sum(delta) AS total FROM processed_events WHERE product_id = ?) AS events
                WHERE product_id = ? AND quantity <> events.total""")) {
            update.setObject(1, productId);
            update.setObject(2, productId);
            changed = update.executeUpdate() == 1;
        }
        // Without any events the product should not be listed at all.
        try (var delete = connection.prepareStatement("""
                DELETE FROM stock_view WHERE product_id = ?
                AND NOT EXISTS (SELECT 1 FROM processed_events WHERE product_id = ?)""")) {
            delete.setObject(1, productId);
            delete.setObject(2, productId);
            if (delete.executeUpdate() == 1) {
                return !created;
            }
        }
        return created || changed;
    }

    /**
     * Creates the row if it is missing, so that there is always one to lock. Returns whether it did.
     * Overridable so that tests can pause here, between locking and summing.
     */
    protected boolean lockTotal(Connection connection, UUID productId) throws SQLException {
        try (var upsert = connection.prepareStatement("""
                INSERT INTO stock_view (product_id, quantity) VALUES (?, 0)
                ON CONFLICT (product_id) DO UPDATE SET quantity = stock_view.quantity
                RETURNING xmax = 0""")) { // PostgreSQL sets xmax only on a row that already existed
            upsert.setObject(1, productId);
            try (var rows = upsert.executeQuery()) {
                rows.next();
                return rows.getBoolean(1);
            }
        }
    }

    /** A total and the sum of its processed events. Either is null if there is no such row. */
    public record TotalCheck(UUID productId, Long total, Long sumOfEvents) {
    }

    /**
     * Totals and sums for the next {@code limit} products after the given one, or after the start if null.
     * A single query sees a single snapshot, so a projection is either in both numbers or in neither.
     */
    public List<TotalCheck> checkTotals(UUID after, int limit) {
        String next = after == null ? "" : "WHERE product_id > ?";
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("""
                    WITH batch AS (
                        (SELECT product_id FROM stock_view %1$s ORDER BY product_id LIMIT ?)
                        UNION
                        (SELECT DISTINCT product_id FROM processed_events %1$s ORDER BY product_id LIMIT ?)
                        ORDER BY product_id LIMIT ?
                    )
                    SELECT product_id, quantity,
                           (SELECT sum(delta) FROM processed_events e WHERE e.product_id = batch.product_id)
                    FROM batch LEFT JOIN stock_view USING (product_id)
                    ORDER BY product_id""".formatted(next))) {
                int parameter = 1;
                for (int branch = 0; branch < 2; branch++) {
                    if (after != null) {
                        select.setObject(parameter++, after);
                    }
                    select.setInt(parameter++, limit);
                }
                select.setInt(parameter, limit);
                try (var rows = select.executeQuery()) {
                    List<TotalCheck> checks = new ArrayList<>();
                    while (rows.next()) {
                        checks.add(new TotalCheck(rows.getObject(1, UUID.class),
                                rows.getObject(2, Long.class), rows.getObject(3, Long.class)));
                    }
                    return checks;
                }
            }
        });
    }

    private static List<StockView> toViews(PreparedStatement select) throws SQLException {
        try (var rows = select.executeQuery()) {
            List<StockView> views = new ArrayList<>();
            while (rows.next()) {
                views.add(new StockView(rows.getObject("product_id", UUID.class), rows.getLong("quantity")));
            }
            return views;
        }
    }
}
