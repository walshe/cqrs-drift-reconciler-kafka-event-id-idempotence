package example.cqrs.command;

import java.util.Objects;
import java.util.UUID;

/** Requests to move stock. Invalid values are rejected on construction. */
public sealed interface StockCommand {

    UUID productId();

    record ReceiveStock(UUID productId, int quantity) implements StockCommand {
        public ReceiveStock {
            validate(productId, quantity);
        }
    }

    record ShipStock(UUID productId, int quantity) implements StockCommand {
        public ShipStock {
            validate(productId, quantity);
        }
    }

    private static void validate(UUID productId, int quantity) {
        Objects.requireNonNull(productId, "productId");
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive");
        }
    }
}
