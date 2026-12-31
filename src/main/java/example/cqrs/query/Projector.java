package example.cqrs.query;

import example.cqrs.messaging.ProductEvent;

/** Applies events to the read store. Duplicate and out-of-order events have no effect. */
public final class Projector {

    private final ReadStore store;

    public Projector(ReadStore store) {
        this.store = store;
    }

    public void apply(ProductEvent event) {
        store.upsertIfNewer(new ProductView(event.productId(), event.name(), event.priceCents(),
                event.quantity(), event.version(), event.deleted()));
    }
}
