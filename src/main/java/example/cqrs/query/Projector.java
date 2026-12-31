package example.cqrs.query;

import example.cqrs.messaging.ProductEvent;

/** Applies events to the read store. An event that has already been processed has no effect. */
public final class Projector {

    private final ReadStore store;

    public Projector(ReadStore store) {
        this.store = store;
    }

    public void apply(ProductEvent event) {
        store.apply(event);
    }
}
