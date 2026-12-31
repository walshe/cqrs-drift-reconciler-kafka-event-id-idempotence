package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Database.DatabaseException;
import example.cqrs.command.CommandRejectedException;
import example.cqrs.command.StockCommand.ReceiveStock;
import example.cqrs.command.StockCommand.ShipStock;
import example.cqrs.messaging.ProductEvent;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class StockCommandsTest {

    private final TestStores stores = new TestStores(new TestClock());
    private final UUID id = UUID.randomUUID();

    @AfterEach
    void close() {
        stores.close();
    }

    @Test
    void eachMovementChangesTheStockAndStoresOnePendingEvent() {
        stores.commands.handle(new ReceiveStock(id, 10));
        assertStock(10);
        stores.commands.handle(new ReceiveStock(id, 5));
        assertStock(15);
        stores.commands.handle(new ShipStock(id, 3));
        assertStock(12);

        List<ProductEvent> events = stores.pendingEvents();
        assertEquals(List.of(10, 5, -3), events.stream().map(ProductEvent::delta).toList());
        assertTrue(events.stream().allMatch(event -> event.productId().equals(id)));
        assertEquals(3, events.stream().map(ProductEvent::eventId).distinct().count());
    }

    @Test
    void identicalCommandsAreSeparateMovements() {
        stores.commands.handle(new ReceiveStock(id, 5));
        stores.commands.handle(new ReceiveStock(id, 5));

        assertStock(10);
        List<ProductEvent> events = stores.pendingEvents();
        assertEquals(2, events.size());
        assertNotEquals(events.get(0).eventId(), events.get(1).eventId());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
    void quantityMustBePositive(int quantity) {
        // The command cannot even be constructed, so nothing can be stored.
        assertThrows(IllegalArgumentException.class, () -> new ReceiveStock(id, quantity));
        assertThrows(IllegalArgumentException.class, () -> new ShipStock(id, quantity));
    }

    @Test
    void allStockCanBeShippedButNoMore() {
        stores.commands.handle(new ReceiveStock(id, 10));

        assertThrows(CommandRejectedException.class, () -> stores.commands.handle(new ShipStock(id, 11)));
        assertStock(10);
        assertEquals(1, stores.pendingEvents().size());

        stores.commands.handle(new ShipStock(id, 10));
        assertStock(0);
    }

    @Test
    void unknownProductCannotBeShipped() {
        assertThrows(CommandRejectedException.class, () -> stores.commands.handle(new ShipStock(id, 1)));
        assertEquals(OptionalLong.empty(), stores.writeStore.quantity(id));
        assertTrue(stores.pendingEvents().isEmpty());
    }

    @Test
    void concurrentShipmentsCannotOversell() throws Exception {
        try (var threads = Executors.newFixedThreadPool(2)) {
            for (int round = 0; round < 20; round++) {
                UUID product = UUID.randomUUID();
                stores.lose(new ReceiveStock(product, 10));
                var barrier = new CyclicBarrier(2);
                Callable<Boolean> shipment = () -> {
                    barrier.await();
                    try {
                        stores.commands.handle(new ShipStock(product, 6));
                        return true;
                    } catch (CommandRejectedException e) {
                        return false;
                    }
                };
                var first = threads.submit(shipment);
                var second = threads.submit(shipment);

                assertNotEquals(first.get(), second.get());
                assertEquals(OptionalLong.of(4), stores.writeStore.quantity(product));
                assertEquals(1, stores.pendingEvents().stream()
                        .filter(event -> event.productId().equals(product)).count());
            }
        }
    }

    @Test
    void stockChangeRollsBackWhenTheEventCannotBeStored() {
        stores.commands.handle(new ReceiveStock(id, 10));
        stores.writeDatabase.execute("ALTER TABLE events RENAME TO events_offline");
        UUID other = UUID.randomUUID();

        assertThrows(DatabaseException.class, () -> stores.commands.handle(new ReceiveStock(other, 1)));
        assertThrows(DatabaseException.class, () -> stores.commands.handle(new ReceiveStock(id, 1)));
        assertThrows(DatabaseException.class, () -> stores.commands.handle(new ShipStock(id, 1)));

        assertEquals(OptionalLong.empty(), stores.writeStore.quantity(other));
        assertStock(10);
    }

    private void assertStock(long expected) {
        assertEquals(OptionalLong.of(expected), stores.writeStore.quantity(id));
    }
}
