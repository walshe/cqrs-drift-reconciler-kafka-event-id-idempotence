package example.cqrs;

import example.cqrs.command.StockCommand;
import example.cqrs.command.StockCommandHandler;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.OutboxEntry.Status;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.Projector;
import example.cqrs.query.ReadStore;
import example.cqrs.query.StockQueries;
import java.time.Clock;
import java.util.List;

/** Both stores without Kafka, so that tests can decide exactly which events arrive. */
public final class TestStores implements AutoCloseable {

    public final Database writeDatabase = Database.writeSide(
            TestInfrastructure.newDatabase(TestInfrastructure.WRITE_DB));
    public final Database readDatabase = Database.readSide(
            TestInfrastructure.newDatabase(TestInfrastructure.READ_DB));
    public final WriteStore writeStore = new WriteStore(writeDatabase);
    public final ReadStore readStore = new ReadStore(readDatabase);
    public final StockCommandHandler commands;
    public final StockQueries queries = new StockQueries(readStore);
    public final Projector projector = new Projector(readStore);

    public TestStores(Clock clock) {
        commands = new StockCommandHandler(writeStore, clock);
    }

    /** Handles the command and projects its event. */
    public ProductEvent deliver(StockCommand command) {
        ProductEvent event = lose(command);
        projector.apply(event);
        return event;
    }

    /** Handles the command and marks its event published, although it goes nowhere. */
    public synchronized ProductEvent lose(StockCommand command) {
        commands.handle(command);
        OutboxEntry entry = writeStore.pendingEvents(1000).getLast();
        writeStore.markEvent(entry.seq(), Status.PUBLISHED);
        return entry.event();
    }

    public List<ProductEvent> pendingEvents() {
        return writeStore.pendingEvents(1000).stream().map(OutboxEntry::event).toList();
    }

    @Override
    public void close() {
        writeDatabase.close();
        readDatabase.close();
    }
}
