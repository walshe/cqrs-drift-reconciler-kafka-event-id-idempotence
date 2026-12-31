package example.cqrs.query;

import java.util.UUID;

/** A row in the read store. */
public record StockView(UUID productId, long quantity) {
}
