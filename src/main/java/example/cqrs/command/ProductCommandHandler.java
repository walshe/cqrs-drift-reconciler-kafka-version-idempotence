package example.cqrs.command;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import java.time.Clock;
import java.util.UUID;

/** The command side. It knows nothing about the read store. */
public final class ProductCommandHandler {

    private final WriteStore store;
    private final Clock clock;

    public ProductCommandHandler(WriteStore store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    public void handle(ProductCommand command) {
        switch (command) {
            case CreateProduct c -> store.insert(
                    new Product(c.id(), c.name(), c.priceCents(), c.quantity(), 1, false, clock.instant()));
            case UpdateProduct c -> {
                Product current = loadLive(c.id());
                store.update(new Product(c.id(), c.name(), c.priceCents(), c.quantity(),
                        current.version() + 1, false, clock.instant()));
            }
            case DeleteProduct c -> {
                Product current = loadLive(c.id());
                store.update(new Product(c.id(), current.name(), current.priceCents(), current.quantity(),
                        current.version() + 1, true, clock.instant()));
            }
        }
    }

    private Product loadLive(UUID id) {
        return store.find(id)
                .filter(product -> !product.deleted())
                .orElseThrow(() -> new CommandRejectedException("Product " + id + " does not exist"));
    }
}
