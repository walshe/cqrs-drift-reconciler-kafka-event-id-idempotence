package example.cqrs.query;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The query side. It uses only the read store. */
public final class StockQueries {

    private final ReadStore store;

    public StockQueries(ReadStore store) {
        this.store = store;
    }

    public Optional<StockView> byProduct(UUID productId) {
        return store.find(productId);
    }

    public List<StockView> all() {
        return store.findAll();
    }
}
