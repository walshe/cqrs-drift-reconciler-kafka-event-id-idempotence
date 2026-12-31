package example.cqrs.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Await;
import example.cqrs.IdRange;
import example.cqrs.TestClock;
import example.cqrs.TestStores;
import example.cqrs.command.StockCommand.ReceiveStock;
import example.cqrs.command.StockCommand.ShipStock;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ReadStore;
import example.cqrs.query.StockView;
import example.cqrs.reconcile.DriftReport.Drift;
import example.cqrs.reconcile.DriftReport.Outcome;
import example.cqrs.reconcile.Reconciler.Mode;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ReconcilerTest {

    private static final Duration GRACE = Duration.ofSeconds(10);

    private final TestClock clock = new TestClock();
    private final TestStores stores = new TestStores(clock);
    private final Reconciler reconciler = reconcilerWith(stores.readStore, 100);

    private final UUID product = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();

    @AfterEach
    void close() {
        stores.close();
    }

    // ---- Detection and repair

    @Test
    void matchingStoresHaveNoDrift() {
        stores.deliver(new ReceiveStock(product, 10));
        stores.deliver(new ShipStock(product, 10)); // a total of zero is still a total
        clock.advance(GRACE);

        DriftReport report = reconciler.run(Mode.REPAIR);

        assertFalse(report.hasDrift());
        assertEquals(2, report.eventsCompared());
    }

    @Test
    void detectOnlyClassifiesEveryTypeAndChangesNothing() {
        Map<UUID, DriftType> expected = causeEveryTypeOfDrift();
        List<ProductEvent> processedBefore = stores.readStore.findEvents(IdRange.ALL);
        List<StockView> totalsBefore = stores.readStore.findAll();
        List<OutboxEntry> ledgerBefore = stores.writeStore.findEvents(IdRange.ALL);

        DriftReport report = reconciler.run(Mode.DETECT_ONLY);

        assertEquals(6, report.eventsCompared());
        assertEquals(expected, typesById(report));
        assertEquals(List.of(Outcome.DETECTED), outcomes(report));
        assertEquals(processedBefore, stores.readStore.findEvents(IdRange.ALL));
        assertEquals(totalsBefore, stores.readStore.findAll());
        assertEquals(ledgerBefore, stores.writeStore.findEvents(IdRange.ALL));
    }

    @Test
    void repairCorrectsEveryTypeInOneRun() {
        Map<UUID, DriftType> expected = causeEveryTypeOfDrift();
        List<OutboxEntry> ledgerBefore = stores.writeStore.findEvents(IdRange.ALL);

        DriftReport report = reconciler.run(Mode.REPAIR);

        assertEquals(expected, typesById(report));
        assertEquals(List.of(Outcome.REPAIRED), outcomes(report));
        assertFalse(reconciler.run(Mode.DETECT_ONLY).hasDrift());
        assertEquals(ledgerBefore, stores.writeStore.findEvents(IdRange.ALL));
        assertStoresMatch();
    }

    @Test
    void missedEventIsReportedOnlyOnceTheGracePeriodHasElapsed() {
        stores.lose(new ReceiveStock(product, 10));

        clock.advance(GRACE.minusNanos(1));
        assertFalse(reconciler.run(Mode.REPAIR).hasDrift());

        clock.advance(Duration.ofNanos(1));
        assertEquals(1, reconciler.run(Mode.REPAIR).entries().size());
    }

    @Test
    void eventRecordedForAnotherProductCorrectsBothTotals() {
        ProductEvent event = stores.lose(new ReceiveStock(product, 10));
        stores.deliver(new ReceiveStock(other, 1));
        stores.projector.apply(new ProductEvent(event.eventId(), other, 10));

        DriftReport report = reconciler.run(Mode.REPAIR);

        assertEquals(Map.of(event.eventId(), DriftType.ALTERED_EVENT), typesById(report));
        assertStoresMatch();
    }

    @Test
    void unknownEventOfAnUnknownProductLeavesNoTotalBehind() {
        stores.projector.apply(new ProductEvent(UUID.randomUUID(), product, 10));

        assertEquals(List.of(Outcome.REPAIRED), outcomes(reconciler.run(Mode.REPAIR)));

        assertEquals(List.of(), stores.queries.all());
    }

    @Test
    void missingAndInventedTotalsAreWrongTotals() {
        stores.deliver(new ReceiveStock(product, 10));
        stores.deliver(new ShipStock(product, 10));
        stores.readDatabase.execute("DELETE FROM stock_view");
        stores.readDatabase.execute("INSERT INTO stock_view VALUES ('" + other + "', 0)");

        DriftReport report = reconciler.run(Mode.REPAIR);

        assertEquals(Map.of(product, DriftType.WRONG_TOTAL, other, DriftType.WRONG_TOTAL), typesById(report));
        assertEquals(List.of(Outcome.REPAIRED), outcomes(report));
        assertEquals(List.of(new StockView(product, 0)), stores.queries.all());
    }

    @Test
    void oneFailedRepairDoesNotStopTheOthers() {
        ProductEvent failing = stores.lose(new ReceiveStock(product, 10));
        ProductEvent healthy = stores.lose(new ReceiveStock(other, 10));
        clock.advance(GRACE);
        var brokenForOne = new ReadStore(stores.readDatabase) {
            @Override
            public boolean apply(ProductEvent event) {
                if (event.equals(failing)) {
                    throw new IllegalStateException("Injected repair failure");
                }
                return super.apply(event);
            }
        };

        var outcomes = reconcilerWith(brokenForOne, 100).run(Mode.REPAIR).entries().stream()
                .collect(Collectors.toMap(entry -> entry.drift().id(), DriftReport.Entry::outcome));

        assertEquals(Map.of(failing.eventId(), Outcome.FAILED, healthy.eventId(), Outcome.REPAIRED), outcomes);
    }

    // ---- Batches

    @Test
    void everyEventIsComparedOnceAcrossBatches() {
        List<ProductEvent> events = inIdOrder(Stream.generate(() -> stores.deliver(new ReceiveStock(product, 1)))
                .limit(10).toList());
        for (int lost : List.of(0, 5, 9)) {
            forget(events.get(lost));
        }
        clock.advance(GRACE);
        var rowsPerQuery = new ArrayList<Integer>();
        var counting = new ReadStore(stores.readDatabase) {
            @Override
            public List<ProductEvent> findEvents(IdRange range) {
                List<ProductEvent> rows = super.findEvents(range);
                rowsPerQuery.add(rows.size());
                return rows;
            }
        };

        DriftReport report = reconcilerWith(counting, 3).run(Mode.REPAIR);

        assertEquals(10, report.eventsCompared());
        assertEquals(Stream.of(0, 5, 9).map(i -> events.get(i).eventId()).toList(), driftedIds(report));
        assertTrue(rowsPerQuery.size() >= 4 && rowsPerQuery.stream().allMatch(rows -> rows <= 3),
                rowsPerQuery::toString);
        assertStoresMatch();
    }

    @Test
    void everyTotalIsCheckedAcrossBatches() {
        List<UUID> products = Stream.generate(UUID::randomUUID).limit(9).sorted(IdRange.ID_ORDER).toList();
        products.forEach(id -> stores.deliver(new ReceiveStock(id, 10)));
        // The first and last have no total at all, so a batch must combine both tables.
        stores.readDatabase.execute("DELETE FROM stock_view WHERE product_id IN ('%s', '%s')"
                .formatted(products.get(0), products.get(8)));
        stores.readDatabase.execute("UPDATE stock_view SET quantity = 999 WHERE product_id = '%s'"
                .formatted(products.get(4)));

        for (int batchSize = 1; batchSize <= 10; batchSize++) {
            DriftReport report = reconcilerWith(stores.readStore, batchSize).run(Mode.DETECT_ONLY);
            assertEquals(List.of(products.get(0), products.get(4), products.get(8)), driftedIds(report),
                    "batch size " + batchSize);
        }
        reconcilerWith(stores.readStore, 3).run(Mode.REPAIR);
        assertStoresMatch();
    }

    @Test
    void emptyReadStoreIsRebuiltInBatches() {
        for (int i = 0; i < 6; i++) {
            stores.deliver(new ReceiveStock(product, 10));
            stores.deliver(new ShipStock(product, 7));
            stores.deliver(new ReceiveStock(other, 1));
        }
        stores.readDatabase.execute("DELETE FROM processed_events");
        stores.readDatabase.execute("DELETE FROM stock_view");
        clock.advance(GRACE);

        DriftReport report = reconcilerWith(stores.readStore, 5).run(Mode.REPAIR);

        assertEquals(18, report.entries().size());
        assertTrue(report.entries().stream().allMatch(entry -> entry.drift().type() == DriftType.MISSED_EVENT));
        assertEquals(List.of(Outcome.REPAIRED), outcomes(report));
        assertStoresMatch();
    }

    /** Java and PostgreSQL disagree on the order of ids whose first or ninth byte is 0x80 or higher. */
    @Test
    void batchesFollowTheDatabaseOrderOfIds() {
        List<UUID> ids = Stream.of(
                "00000000-0000-0000-0000-000000000000",
                "10000000-0000-0000-7fff-ffffffffffff",
                "10000000-0000-0000-8000-000000000000",
                "7fffffff-ffff-ffff-ffff-ffffffffffff",
                "80000000-0000-0000-0000-000000000000",
                "ffffffff-ffff-ffff-ffff-ffffffffffff").map(UUID::fromString).toList();
        // Alternate, so that the end of a batch sometimes comes from one store and sometimes from the other.
        for (int i = 0; i < ids.size(); i++) {
            var event = new ProductEvent(ids.get(i), product, 1);
            if (i % 2 == 0) {
                stores.writeStore.record(event, clock.instant());
            } else {
                stores.readStore.apply(event);
            }
        }
        clock.advance(GRACE);

        for (int batchSize = 1; batchSize <= 7; batchSize++) {
            DriftReport report = reconcilerWith(stores.readStore, batchSize).run(Mode.DETECT_ONLY);
            assertEquals(6, report.eventsCompared(), "batch size " + batchSize);
            assertEquals(ids, driftedIds(report), "batch size " + batchSize);
        }
    }

    // ---- Concurrency

    @Test
    void movementsProjectedDuringARunAreNotReported() {
        stores.deliver(new ReceiveStock(product, 10));
        clock.advance(GRACE);
        // Stores and projects movements just before and just after each read of the read store.
        var busy = new ReadStore(stores.readDatabase) {
            private void move() {
                stores.deliver(new ReceiveStock(product, 2));
                stores.deliver(new ReceiveStock(UUID.randomUUID(), 1));
            }

            @Override
            public List<ProductEvent> findEvents(IdRange range) {
                move();
                List<ProductEvent> events = super.findEvents(range);
                move();
                return events;
            }

            @Override
            public List<TotalCheck> checkTotals(UUID after, int limit) {
                // Bounded, because each new product may add another batch.
                if (after == null) {
                    move();
                }
                List<TotalCheck> checks = super.checkTotals(after, limit);
                move();
                return checks;
            }
        };

        assertEquals(List.of(), reconcilerWith(busy, 100).run(Mode.DETECT_ONLY).entries());
    }

    @Test
    void missedEventThatArrivesAfterItsRepairIsNotCountedAgain() {
        stores.deliver(new ReceiveStock(product, 10));
        ProductEvent missed = stores.lose(new ShipStock(product, 3));
        clock.advance(GRACE);
        assertEquals(List.of(Outcome.REPAIRED), outcomes(reconciler.run(Mode.REPAIR)));
        assertTotal(7);

        stores.projector.apply(missed);

        assertTotal(7);
    }

    @Test
    void missedEventThatArrivesBeforeItsRepairIsSkipped() {
        ProductEvent missed = stores.lose(new ReceiveStock(product, 10));
        clock.advance(GRACE);
        Drift observed = reconciler.run(Mode.DETECT_ONLY).entries().getFirst().drift();

        stores.projector.apply(missed);

        assertEquals(Outcome.SKIPPED, reconciler.repair(observed));
        assertTotal(10);
    }

    @Test
    void otherRepairsAreSkippedIfNothingIsWrongAnyMore() {
        ProductEvent event = stores.deliver(new ReceiveStock(product, 10));

        for (var drift : List.of(
                new Drift(DriftType.UNKNOWN_EVENT, UUID.randomUUID(), product, ""),
                new Drift(DriftType.ALTERED_EVENT, event.eventId(), product, ""),
                new Drift(DriftType.WRONG_TOTAL, product, product, ""),
                new Drift(DriftType.WRONG_TOTAL, other, other, ""))) {
            assertEquals(Outcome.SKIPPED, reconciler.repair(drift), drift.type().name());
        }
        assertEquals(List.of(new StockView(product, 10)), stores.queries.all());
    }

    /** The id is recorded but not committed, so the rebuild cannot see it and the projection must add it. */
    @Test
    void eventProjectedAroundARebuildIsCountedOnce() throws Exception {
        stores.deliver(new ReceiveStock(product, 10));
        corruptTotal();
        ProductEvent event = stores.lose(new ReceiveStock(product, 5));
        var recorded = new CountDownLatch(1);
        var rebuilt = new CountDownLatch(1);
        var pausing = new ReadStore(stores.readDatabase) {
            @Override
            protected void addToTotal(Connection connection, ProductEvent e) throws SQLException {
                recorded.countDown();
                await(rebuilt);
                super.addToTotal(connection, e);
            }
        };

        try (var threads = Executors.newSingleThreadExecutor()) {
            var projection = threads.submit(() -> pausing.apply(event));
            await(recorded);
            assertTrue(stores.readStore.rebuildTotal(product));
            assertTotal(10);
            rebuilt.countDown();
            assertTrue(projection.get());
        }
        assertTotal(15);
    }

    /** The rebuild holds the lock, so the projection must wait and then add to the new total. */
    @Test
    void eventProjectedWhileARebuildHoldsTheLockIsCountedOnce() throws Exception {
        stores.deliver(new ReceiveStock(product, 10));
        corruptTotal();
        ProductEvent event = stores.lose(new ReceiveStock(product, 5));
        try (var threads = Executors.newSingleThreadExecutor()) {
            var pausing = new ReadStore(stores.readDatabase) {
                @Override
                protected boolean lockTotal(Connection connection, UUID productId) throws SQLException {
                    boolean created = super.lockTotal(connection, productId);
                    threads.submit(() -> stores.readStore.apply(event));
                    awaitBlockedTransaction();
                    return created;
                }
            };
            assertTrue(pausing.rebuildTotal(product));
        } // waits for the projection
        assertTotal(15);
    }

    /** An event committed while the rebuild waits for the lock must be in the sum. */
    @Test
    void eventCommittedWhileARebuildWaitsForTheLockIsCountedOnce() throws Exception {
        stores.deliver(new ReceiveStock(product, 10));
        corruptTotal();
        ProductEvent event = stores.lose(new ReceiveStock(product, 5));
        try (var threads = Executors.newSingleThreadExecutor()) {
            var pausing = new ReadStore(stores.readDatabase) {
                @Override
                protected void addToTotal(Connection connection, ProductEvent e) throws SQLException {
                    super.addToTotal(connection, e);
                    threads.submit(() -> stores.readStore.rebuildTotal(product));
                    awaitBlockedTransaction();
                }
            };
            pausing.apply(event);
        }
        assertTotal(15);
    }

    @Test
    void projectionAndRepairCanRunSideBySide() throws Exception {
        List<ProductEvent> events = new ArrayList<>();
        for (int i = 0; i < 150; i++) {
            events.add(stores.lose(new ReceiveStock(i % 2 == 0 ? product : other, 1)));
        }
        clock.advance(GRACE);
        try (var threads = Executors.newFixedThreadPool(3)) {
            var projection = threads.submit(() -> events.forEach(stores.projector::apply));
            var repair = threads.submit(() -> reconcilerWith(stores.readStore, 10).run(Mode.REPAIR));
            var rebuilds = threads.submit(() -> {
                while (!projection.isDone()) {
                    stores.readStore.rebuildTotal(product);
                    stores.readStore.rebuildTotal(other);
                }
            });
            projection.get();
            rebuilds.get();
            assertFalse(outcomes(repair.get()).contains(Outcome.FAILED));
        }
        assertStoresMatch();
    }

    // ---- Helpers

    /** Returns the expected type for each event or product id. */
    private Map<UUID, DriftType> causeEveryTypeOfDrift() {
        UUID altered = UUID.randomUUID();
        UUID wrong = UUID.randomUUID();
        stores.deliver(new ReceiveStock(product, 10));
        stores.deliver(new ReceiveStock(wrong, 10));
        ProductEvent missedEvent = stores.lose(new ShipStock(product, 3));
        ProductEvent unknownEvent = new ProductEvent(UUID.randomUUID(), other, 4);
        stores.deliver(new ReceiveStock(other, 1));
        stores.projector.apply(unknownEvent);
        ProductEvent alteredEvent = stores.lose(new ReceiveStock(altered, 5));
        stores.projector.apply(new ProductEvent(alteredEvent.eventId(), altered, 50));
        stores.readDatabase.execute("UPDATE stock_view SET quantity = 999 WHERE product_id = '" + wrong + "'");
        clock.advance(GRACE);
        return Map.of(missedEvent.eventId(), DriftType.MISSED_EVENT,
                unknownEvent.eventId(), DriftType.UNKNOWN_EVENT,
                alteredEvent.eventId(), DriftType.ALTERED_EVENT,
                wrong, DriftType.WRONG_TOTAL);
    }

    /** Removes the event from the read store as if it had never arrived. */
    private void forget(ProductEvent event) {
        assertTrue(stores.readStore.removeEvent(event.eventId()));
    }

    private void corruptTotal() {
        stores.readDatabase.execute("UPDATE stock_view SET quantity = 999");
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(8, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void awaitBlockedTransaction() {
        try {
            Await.until("a transaction is waiting for the lock", () ->
                    stores.readDatabase.inTransaction(connection -> {
                        try (var select = connection.prepareStatement("""
                                SELECT 1 FROM pg_stat_activity
                                WHERE datname = current_database() AND wait_event_type = 'Lock'""");
                             var rows = select.executeQuery()) {
                            return rows.next();
                        }
                    }));
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private void assertTotal(long expected) {
        assertEquals(expected, stores.queries.byProduct(product).orElseThrow().quantity());
    }

    /** Compares the totals directly, independently of what the reconciler considers a match. */
    private void assertStoresMatch() {
        List<StockView> written = stores.writeDatabase.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM stock ORDER BY product_id");
                 var rows = select.executeQuery()) {
                List<StockView> stock = new ArrayList<>();
                while (rows.next()) {
                    stock.add(new StockView(rows.getObject(1, UUID.class), rows.getLong(2)));
                }
                return stock;
            }
        });
        assertEquals(written, stores.readStore.findAll());
    }

    private static List<ProductEvent> inIdOrder(List<ProductEvent> events) {
        return events.stream().sorted((a, b) -> IdRange.ID_ORDER.compare(a.eventId(), b.eventId())).toList();
    }

    private static List<UUID> driftedIds(DriftReport report) {
        return report.entries().stream().map(entry -> entry.drift().id()).toList();
    }

    /** Fails if an id is reported more than once. */
    private static Map<UUID, DriftType> typesById(DriftReport report) {
        return report.entries().stream()
                .collect(Collectors.toMap(entry -> entry.drift().id(), entry -> entry.drift().type()));
    }

    private static List<Outcome> outcomes(DriftReport report) {
        return report.entries().stream().map(DriftReport.Entry::outcome).distinct().toList();
    }

    private Reconciler reconcilerWith(ReadStore readStore, int batchSize) {
        return new Reconciler(stores.writeStore, readStore, GRACE, batchSize, clock);
    }
}
