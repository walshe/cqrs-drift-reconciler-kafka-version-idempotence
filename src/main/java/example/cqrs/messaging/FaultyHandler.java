package example.cqrs.messaging;

import java.util.UUID;

/** Wraps a handler and fails for one chosen product, like a projection bug. Off unless requested. */
public final class FaultyHandler implements EventHandler {

    private final EventHandler delegate;
    private volatile UUID failingProduct;

    public FaultyHandler(EventHandler delegate) {
        this.delegate = delegate;
    }

    /** Fails every event for this product from now on; null turns the fault off. */
    public void failFor(UUID productId) {
        failingProduct = productId;
    }

    @Override
    public void handle(ProductEvent event) {
        if (event.productId().equals(failingProduct)) {
            throw new IllegalStateException("Injected projection failure");
        }
        delegate.handle(event);
    }
}
