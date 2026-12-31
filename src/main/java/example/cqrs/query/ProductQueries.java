package example.cqrs.query;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The query side. It uses only the read store and hides tombstones. */
public final class ProductQueries {

    private final ReadStore store;

    public ProductQueries(ReadStore store) {
        this.store = store;
    }

    public Optional<ProductView> byId(UUID id) {
        return store.find(id).filter(view -> !view.deleted());
    }

    public List<ProductView> all() {
        return store.findLive();
    }
}
