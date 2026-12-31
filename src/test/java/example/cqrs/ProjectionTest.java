package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ProductView;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ProjectionTest {

    private final TestStores stores = new TestStores(new TestClock());
    private final UUID id = UUID.randomUUID();

    @AfterEach
    void close() {
        stores.close();
    }

    @Test
    void queriesSeeChangesOnlyAfterProjection() {
        stores.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        assertTrue(stores.queries.byId(id).isEmpty());

        stores.pendingEvents().forEach(stores.projector::apply);
        ProductView lamp = new ProductView(id, "Lamp", 1000, 5, 1, false);
        assertEquals(lamp, stores.queries.byId(id).orElseThrow());
        assertEquals(List.of(lamp), stores.queries.all());

        stores.commands.handle(new UpdateProduct(id, "Lamp", 900, 5));
        assertEquals(1000, stores.queries.byId(id).orElseThrow().priceCents());
        stores.pendingEvents().forEach(stores.projector::apply);
        assertEquals(900, stores.queries.byId(id).orElseThrow().priceCents());
    }

    @Test
    void deletedProductsAreHiddenButKeptAsTombstones() {
        stores.deliver(new CreateProduct(id, "Lamp", 1000, 5));
        stores.deliver(new DeleteProduct(id));

        assertTrue(stores.queries.byId(id).isEmpty());
        assertTrue(stores.queries.all().isEmpty());
        assertTrue(stores.readStore.find(id).orElseThrow().deleted());
    }

    @Test
    void duplicateAndOutOfOrderEventsHaveNoEffect() {
        stores.projector.apply(event(1, "one", false));
        stores.projector.apply(event(3, "three", false));
        stores.projector.apply(event(3, "three", false));
        stores.projector.apply(event(2, "two", false));

        assertEquals(List.of(new ProductView(id, "three", 1, 1, 3, false)), stores.readStore.findAll());
    }

    @Test
    void lateEventDoesNotResurrectADeletedProduct() {
        stores.projector.apply(event(3, "three", true));
        stores.projector.apply(event(2, "two", false));

        assertTrue(stores.queries.byId(id).isEmpty());
        assertEquals(3, stores.readStore.find(id).orElseThrow().version());
    }

    @Test
    void highestVersionWinsWhenEventsAreAppliedConcurrently() throws Exception {
        int writers = 4;
        var barrier = new CyclicBarrier(writers);
        var threads = Executors.newFixedThreadPool(writers);
        try {
            for (int round = 0; round < 25; round++) {
                UUID product = UUID.randomUUID();
                List<Long> versions = new ArrayList<>(List.of(1L, 2L, 3L, 4L));
                Collections.shuffle(versions);
                List<Future<?>> writes = new ArrayList<>();
                for (long version : versions) {
                    writes.add(threads.submit(() -> {
                        barrier.await();
                        stores.projector.apply(new ProductEvent(product, version, "v" + version, 1, 1, false));
                        return null;
                    }));
                }
                for (Future<?> write : writes) {
                    write.get();
                }
                assertEquals(new ProductView(product, "v4", 1, 1, 4, false),
                        stores.readStore.find(product).orElseThrow());
            }
        } finally {
            threads.shutdownNow();
        }
    }

    private ProductEvent event(long version, String name, boolean deleted) {
        return new ProductEvent(id, version, name, 1, 1, deleted);
    }
}
