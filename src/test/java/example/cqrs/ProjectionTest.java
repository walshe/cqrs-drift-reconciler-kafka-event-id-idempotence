package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Database.DatabaseException;
import example.cqrs.command.StockCommand.ReceiveStock;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.StockView;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ProjectionTest {

    private final TestStores stores = new TestStores(new TestClock());
    private final UUID id = UUID.randomUUID();

    @AfterEach
    void close() {
        stores.close();
    }

    @Test
    void queriesSeeMovementsOnlyAfterProjection() {
        stores.commands.handle(new ReceiveStock(id, 10));
        assertTrue(stores.queries.byProduct(id).isEmpty());

        stores.pendingEvents().forEach(stores.projector::apply);
        assertEquals(List.of(new StockView(id, 10)), stores.queries.all());

        ProductEvent late = stores.lose(new ReceiveStock(id, 5));
        assertTotal(10);
        stores.projector.apply(late);
        assertTotal(15);
    }

    @Test
    void repeatedEventIsCountedOnce() {
        ProductEvent event = event(5);

        assertTrue(stores.readStore.apply(event));
        assertFalse(stores.readStore.apply(event));

        assertTotal(5);
        assertEquals(List.of(event), stores.readStore.findEvents(IdRange.ALL));
    }

    @Test
    void differentEventsWithEqualContentsAreBothCounted() {
        stores.projector.apply(event(5));
        stores.projector.apply(event(5));

        assertTotal(10);
    }

    @Test
    void concurrentCopiesAreCountedOnce() throws Exception {
        int copies = 4; // fewer than the pool's connections
        var barrier = new CyclicBarrier(copies);
        try (var threads = Executors.newFixedThreadPool(copies)) {
            for (int round = 1; round <= 25; round++) {
                ProductEvent event = event(5);
                List<Future<Boolean>> results = new ArrayList<>();
                for (int copy = 0; copy < copies; copy++) {
                    results.add(threads.submit(() -> {
                        barrier.await();
                        return stores.readStore.apply(event);
                    }));
                }
                int applied = 0;
                for (Future<Boolean> result : results) {
                    applied += result.get() ? 1 : 0;
                }
                assertEquals(1, applied);
                assertTotal(5L * round);
            }
        }
    }

    @Test
    void shipmentMayArriveBeforeItsReceipt() {
        stores.projector.apply(event(-3));
        assertTotal(-3);
        stores.projector.apply(event(10));
        assertTotal(7);
    }

    @Test
    void idIsNotRecordedIfTheTotalCannotBeChanged() {
        ProductEvent event = event(5);
        stores.readDatabase.execute("ALTER TABLE stock_view RENAME TO stock_view_offline");
        assertThrows(DatabaseException.class, () -> stores.projector.apply(event));
        stores.readDatabase.execute("ALTER TABLE stock_view_offline RENAME TO stock_view");

        assertTrue(stores.readStore.findEvents(IdRange.ALL).isEmpty());
        assertTrue(stores.readStore.findAll().isEmpty());

        stores.projector.apply(event);
        assertTotal(5);
    }

    private ProductEvent event(int delta) {
        return new ProductEvent(UUID.randomUUID(), id, delta);
    }

    private void assertTotal(long expected) {
        assertEquals(expected, stores.queries.byProduct(id).orElseThrow().quantity());
    }
}
