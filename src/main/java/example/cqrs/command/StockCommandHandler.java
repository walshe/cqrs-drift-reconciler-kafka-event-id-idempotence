package example.cqrs.command;

import example.cqrs.command.StockCommand.ReceiveStock;
import example.cqrs.command.StockCommand.ShipStock;
import example.cqrs.messaging.ProductEvent;
import java.time.Clock;
import java.util.UUID;

/** The command side. It knows nothing about the read store. */
public final class StockCommandHandler {

    private final WriteStore store;
    private final Clock clock;

    public StockCommandHandler(WriteStore store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    /** @throws CommandRejectedException if a shipment exceeds the stock */
    public void handle(StockCommand command) {
        int delta = switch (command) {
            case ReceiveStock c -> c.quantity();
            case ShipStock c -> -c.quantity();
        };
        // The id is created here, once. If the relay created it, a repeated send would look like a new event.
        store.record(new ProductEvent(UUID.randomUUID(), command.productId(), delta), clock.instant());
    }
}
