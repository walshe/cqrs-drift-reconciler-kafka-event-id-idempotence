package example.cqrs;

import example.cqrs.command.StockCommand.ReceiveStock;
import example.cqrs.command.StockCommand.ShipStock;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.Reconciler;
import example.cqrs.reconcile.Reconciler.Mode;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.common.KafkaException;

/** Repeats, delays and loses events in realistic ways, and shows that each one still counts exactly once. */
final class Demo {

    private final Application app;
    private final PrintStream out;
    private final Duration timeout;
    /** Has no grace period, so it reports every difference that exists right now. */
    private final Reconciler strictCheck;

    /** Products of this run. The databases may hold others from earlier runs, which are not printed. */
    private final Map<UUID, String> products = new LinkedHashMap<>();
    private final UUID keyboard = addProduct("Keyboard");
    private final UUID mouse = addProduct("Mouse");

    Demo(Application app, PrintStream out, Duration timeout) {
        this.app = app;
        this.out = out;
        this.timeout = timeout;
        this.strictCheck = new Reconciler(app.writeStore, app.readStore, Duration.ZERO,
                app.settings.reconcileBatchSize(), Clock.systemUTC());
    }

    /** Returns the process exit status: 0 if the stores match at the end, otherwise 1. */
    int run() throws InterruptedException {
        normalFlow();
        everythingTwice();
        lateEvent();
        skippedOffsets();
        deadLetteredEvent();
        manualEdit();
        return finalCheck();
    }

    private void normalFlow() throws InterruptedException {
        heading("1. Normal flow: ledger -> Kafka -> read store");
        app.startConsumer();
        app.commands.handle(new ReceiveStock(keyboard, 10));
        app.commands.handle(new ReceiveStock(mouse, 25));
        app.commands.handle(new ShipStock(keyboard, 3));
        show("Received 10 keyboards and 25 mice, shipped 3 keyboards; the relay has not run yet:");
        publish();
        waitForConsumer();
        show("After the relay and the consumer:");
    }

    private void everythingTwice() throws InterruptedException {
        heading("2. Every event is delivered a second time");
        show("Before:");
        app.stopConsumer();
        long[] records = new long[1];
        moveOffsets(() -> records[0] = app.topics.rewindToStart());
        out.println("Moved the consumer back to the start of the topic (" + records[0] + " records).");
        app.startConsumer();
        waitForConsumer();
        show("All of them were delivered again, and nothing changed:");
    }

    private void lateEvent() throws InterruptedException {
        heading("3. An event is repaired first and delivered later");
        app.stopConsumer();
        app.commands.handle(new ReceiveStock(keyboard, 5));
        publish();
        show("Received 5 keyboards. The event is waiting in Kafka, but nobody is reading:");
        reconcile();
        app.startConsumer();
        waitForConsumer();
        show("The consumer is back and has read the late event, which was not counted again:");
    }

    private void skippedOffsets() throws InterruptedException {
        heading("4. The consumer's offsets are moved past an event");
        app.stopConsumer();
        app.commands.handle(new ShipStock(mouse, 5));
        publish();
        moveOffsets(app.topics::skipToEnd);
        app.startConsumer();
        waitForConsumer();
        show("Shipped 5 mice. The consumer is running and up to date, but never saw the event:");
        reconcile();
    }

    private void deadLetteredEvent() throws InterruptedException {
        heading("5. An event cannot be processed and goes to the dead-letter topic");
        long before = app.topics.deadLetterCount();
        app.projection.failFor(keyboard);
        app.commands.handle(new ShipStock(keyboard, 2));
        publish();
        waitUntil("the event is dead-lettered", () -> app.topics.deadLetterCount() > before);
        waitForConsumer();
        app.projection.failFor(null);
        show("Shipped 2 keyboards. The consumer gave up on the event and moved on:");
        reconcile();
    }

    private void manualEdit() throws InterruptedException {
        heading("6. Someone edits a total in the read database; background workers notice");
        show("Before:");
        app.readDatabase.execute("UPDATE stock_view SET quantity = 999 WHERE product_id = '" + keyboard + "'");
        show("After the edit:");
        try (var workers = new BackgroundWorkers(app.relay, Duration.ofMillis(100),
                app.reconciler, Duration.ofMillis(200), this::printReport)) {
            // If this times out, the final check reports what is still wrong.
            poll(() -> !strictCheck.run(Mode.DETECT_ONLY).hasDrift());
        }
        show("After the background run:");
    }

    private int finalCheck() {
        heading("Final check");
        DriftReport report = strictCheck.run(Mode.DETECT_ONLY);
        if (report.hasDrift()) {
            printReport(report);
            out.println("FAILED: the stores still differ.");
            return 1;
        }
        out.println("OK: the stores match (" + report.eventsCompared() + " events compared, "
                + "including earlier runs).");
        return 0;
    }

    private void reconcile() throws InterruptedException {
        Thread.sleep(app.settings.gracePeriod().plusMillis(50)); // until then it could be normal delay
        printReport(app.reconciler.run(Mode.REPAIR));
        show("After reconciliation:");
    }

    private void publish() throws InterruptedException {
        waitUntil("all events are published", () -> {
            app.relay.runOnce();
            return app.writeStore.pendingEvents(1).isEmpty();
        });
    }

    private void waitForConsumer() throws InterruptedException {
        waitUntil("the consumer has caught up", app.topics::consumerHasCaughtUp);
    }

    private void moveOffsets(Runnable move) throws InterruptedException {
        waitUntil("the offsets can be moved", () -> {
            try {
                move.run();
                return true;
            } catch (KafkaException e) {
                return false; // a consumer from an interrupted run may still count as a member for a while
            }
        });
    }

    private void waitUntil(String description, BooleanSupplier condition) throws InterruptedException {
        if (!poll(condition)) {
            throw new IllegalStateException("Timed out waiting until " + description);
        }
    }

    private boolean poll(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(50);
        }
        return true;
    }

    private UUID addProduct(String name) {
        UUID id = UUID.randomUUID();
        products.put(id, name);
        return id;
    }

    private void heading(String text) {
        out.println();
        out.println("=== " + text + " ===");
    }

    private void show(String description) {
        out.println(description);
        products.forEach((id, name) -> {
            var written = app.writeStore.quantity(id);
            var read = app.readStore.find(id);
            out.printf("    %-10s write store %4s   read store %4s%n", name,
                    written.isPresent() ? written.getAsLong() : "-",
                    read.isPresent() ? read.get().quantity() : "-");
        });
    }

    private void printReport(DriftReport report) {
        for (DriftReport.Entry entry : report.entries()) {
            var drift = entry.drift();
            out.printf("  >> reconciler: %s %s, %s -> %s%n",
                    products.getOrDefault(drift.productId(), "earlier product " + drift.productId()),
                    drift.type(), drift.detail(), entry.outcome());
        }
    }
}
