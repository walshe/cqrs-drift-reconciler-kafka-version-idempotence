package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.command.CommandRejectedException;
import example.cqrs.command.ConflictException;
import example.cqrs.command.Product;
import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.messaging.ProductEvent;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ProductCommandsTest {

    private final TestClock clock = new TestClock();
    private final TestStores stores = new TestStores(clock);
    private final UUID id = UUID.randomUUID();

    @AfterEach
    void close() {
        stores.close();
    }

    @Test
    void createUpdateAndDeleteEachStoreTheNextVersionAndOneEvent() {
        stores.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        assertEquals(new Product(id, "Lamp", 1000, 5, 1, false, clock.instant()), stored());

        stores.commands.handle(new UpdateProduct(id, "Desk lamp", 1200, 4));
        assertEquals(new Product(id, "Desk lamp", 1200, 4, 2, false, clock.instant()), stored());

        stores.commands.handle(new DeleteProduct(id));
        assertEquals(new Product(id, "Desk lamp", 1200, 4, 3, true, clock.instant()), stored());

        assertEquals(List.of(
                new ProductEvent(id, 1, "Lamp", 1000, 5, false),
                new ProductEvent(id, 2, "Desk lamp", 1200, 4, false),
                new ProductEvent(id, 3, "Desk lamp", 1200, 4, true)), stores.pendingEvents());
    }

    @Test
    void invalidValuesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new CreateProduct(id, " ", 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new CreateProduct(id, "Lamp", -1, 1));
        assertThrows(IllegalArgumentException.class, () -> new CreateProduct(id, "Lamp", 1, -1));
        assertThrows(IllegalArgumentException.class, () -> new UpdateProduct(id, null, 1, 1));
        assertThrows(IllegalArgumentException.class, () -> new UpdateProduct(id, "Lamp", -1, 1));
        assertThrows(IllegalArgumentException.class, () -> new UpdateProduct(id, "Lamp", 1, -1));
        // The command cannot even be constructed, so nothing can have been stored.
        assertTrue(stores.writeStore.findAll().isEmpty());
        assertTrue(stores.pendingEvents().isEmpty());
    }

    @Test
    void unknownProductsCannotBeUpdatedOrDeleted() {
        assertThrows(CommandRejectedException.class,
                () -> stores.commands.handle(new UpdateProduct(id, "Lamp", 1, 1)));
        assertThrows(CommandRejectedException.class, () -> stores.commands.handle(new DeleteProduct(id)));
        assertTrue(stores.pendingEvents().isEmpty());
    }

    @Test
    void deletedProductsCannotBeChangedOrRecreated() {
        stores.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        stores.commands.handle(new DeleteProduct(id));

        assertThrows(CommandRejectedException.class,
                () -> stores.commands.handle(new CreateProduct(id, "Lamp", 1, 1)));
        assertThrows(CommandRejectedException.class,
                () -> stores.commands.handle(new UpdateProduct(id, "Lamp", 1, 1)));
        assertThrows(CommandRejectedException.class, () -> stores.commands.handle(new DeleteProduct(id)));
        assertEquals(2, stores.pendingEvents().size());
    }

    @Test
    void onlyOneOfTwoConcurrentSavesSucceeds() throws Exception {
        stores.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        var barrier = new CyclicBarrier(2);

        int conflicts = 0;
        var threads = Executors.newFixedThreadPool(2);
        try {
            var saves = List.of(threads.submit(saveVersion2("A", barrier)), threads.submit(saveVersion2("B", barrier)));
            for (var save : saves) {
                conflicts += save.get() ? 0 : 1;
            }
        } finally {
            threads.shutdownNow();
        }

        assertEquals(1, conflicts);
        assertEquals(2, stored().version());
        assertEquals(2, stores.pendingEvents().size());
        assertEquals(stored().name(), stores.pendingEvents().getLast().name());
    }

    private Callable<Boolean> saveVersion2(String name, CyclicBarrier barrier) {
        return () -> {
            barrier.await();
            try {
                stores.writeStore.update(new Product(id, name, 1000, 5, 2, false, clock.instant()));
                return true;
            } catch (ConflictException e) {
                return false;
            }
        };
    }

    @Test
    void productChangesRollBackWhenTheEventCannotBeStored() {
        stores.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));
        Product before = stored();
        stores.writeDatabase.execute("ALTER TABLE outbox RENAME TO outbox_offline");
        UUID other = UUID.randomUUID();

        assertThrows(Database.DatabaseException.class,
                () -> stores.commands.handle(new CreateProduct(other, "Chair", 1, 1)));
        assertThrows(Database.DatabaseException.class,
                () -> stores.commands.handle(new UpdateProduct(id, "Changed", 1, 1)));
        assertThrows(Database.DatabaseException.class, () -> stores.commands.handle(new DeleteProduct(id)));

        assertTrue(stores.writeStore.find(other).isEmpty());
        assertEquals(before, stored());
    }

    private Product stored() {
        return stores.writeStore.find(id).orElseThrow();
    }
}
