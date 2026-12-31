package example.cqrs.reconcile;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.IdRange;
import example.cqrs.TestClock;
import example.cqrs.TestStores;
import example.cqrs.command.Product;
import example.cqrs.command.ProductCommand;
import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.DriftReport.Drift;
import example.cqrs.reconcile.DriftReport.Entry;
import example.cqrs.reconcile.DriftReport.Outcome;
import example.cqrs.reconcile.Reconciler.Mode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class ReconcilerTest {

    private static final Duration GRACE = Duration.ofSeconds(10);

    private final TestClock clock = new TestClock();
    private final TestStores stores = new TestStores(clock);
    private final Reconciler reconciler = reconcilerWith(stores.readStore, 100);

    private final UUID missedInsert = UUID.randomUUID();
    private final UUID missedUpdate = UUID.randomUUID();
    private final UUID missedDelete = UUID.randomUUID();
    private final UUID corrupted = UUID.randomUUID();
    private final UUID ahead = UUID.randomUUID();
    private final UUID phantom = UUID.randomUUID();
    private final UUID healthy = UUID.randomUUID();

    @AfterEach
    void close() {
        stores.close();
    }

    @Test
    void matchingStoresHaveNoDrift() {
        stores.deliver(create(healthy));
        clock.advance(GRACE);

        DriftReport report = reconciler.run(Mode.REPAIR);

        assertFalse(report.hasDrift());
        assertEquals(1, report.productsCompared());
    }

    @Test
    void detectOnlyClassifiesEveryTypeAndChangesNothing() {
        causeEveryTypeOfDrift();
        List<ProductView> readBefore = stores.readStore.findAll();
        List<Product> writeBefore = stores.writeStore.findAll();

        DriftReport report = reconciler.run(Mode.DETECT_ONLY);

        assertEquals(7, report.productsCompared());
        assertEquals(everyDriftWith(Outcome.DETECTED), byProduct(report));
        assertEquals(readBefore, stores.readStore.findAll());
        assertEquals(writeBefore, stores.writeStore.findAll());
    }

    @Test
    void repairCorrectsEveryTypeInOneRun() {
        causeEveryTypeOfDrift();
        List<Product> writeBefore = stores.writeStore.findAll();

        assertEquals(everyDriftWith(Outcome.REPAIRED), byProduct(reconciler.run(Mode.REPAIR)));

        assertFalse(reconciler.run(Mode.DETECT_ONLY).hasDrift());
        assertEquals(writeBefore, stores.writeStore.findAll());
        // Compare contents independently of the reconciler's own view of what matches.
        assertEquals(
                writeBefore.stream().map(p -> new ProductView(p.id(), p.name(), p.priceCents(), p.quantity(),
                        p.version(), p.deleted())).toList(),
                stores.readStore.findAll());
    }

    @Test
    void missingChangesAreReportedOnlyOnceTheGracePeriodHasElapsed() {
        stores.deliver(create(missedUpdate));
        stores.deliver(create(missedDelete));
        clock.advance(GRACE);
        stores.lose(create(missedInsert));
        stores.lose(new UpdateProduct(missedUpdate, "Changed", 2, 2));
        stores.lose(new DeleteProduct(missedDelete));

        clock.advance(GRACE.minusNanos(1));
        assertFalse(reconciler.run(Mode.REPAIR).hasDrift());

        clock.advance(Duration.ofNanos(1));
        assertEquals(3, reconciler.run(Mode.REPAIR).entries().size());
    }

    @Test
    void productThatWasNeverProjectedAndThenDeletedIsRepairedAsATombstone() {
        stores.lose(create(missedInsert));
        stores.lose(new DeleteProduct(missedInsert));
        clock.advance(GRACE);

        assertEquals(DriftType.MISSED_INSERT,
                reconciler.run(Mode.REPAIR).entries().getFirst().drift().type());

        assertTrue(stores.readStore.find(missedInsert).orElseThrow().deleted());
        assertTrue(stores.queries.byId(missedInsert).isEmpty());
    }

    @Test
    void repairDoesNotOverwriteANewerProjection() {
        stores.deliver(create(missedUpdate));
        stores.lose(new UpdateProduct(missedUpdate, "Second", 2, 2));
        clock.advance(GRACE);
        Drift observed = reconciler.run(Mode.DETECT_ONLY).entries().getFirst().drift();

        stores.deliver(new UpdateProduct(missedUpdate, "Third", 3, 3));

        assertEquals(Outcome.SKIPPED, reconciler.repair(observed));
        assertEquals(new ProductView(missedUpdate, "Third", 3, 3, 3, false),
                stores.readStore.find(missedUpdate).orElseThrow());
    }

    @Test
    void insertRepairIsSkippedIfTheDelayedEventArrivesFirst() {
        stores.lose(create(missedInsert));
        clock.advance(GRACE);
        Drift observed = reconciler.run(Mode.DETECT_ONLY).entries().getFirst().drift();

        stores.projector.apply(new ProductEvent(missedInsert, 1, "Original", 1, 1, false));

        assertEquals(Outcome.SKIPPED, reconciler.repair(observed));
        assertFalse(reconciler.run(Mode.DETECT_ONLY).hasDrift());
    }

    @Test
    void delayedEventAfterRepairIsIgnored() {
        stores.deliver(create(missedUpdate));
        stores.lose(new UpdateProduct(missedUpdate, "Second", 2, 2));
        stores.lose(new UpdateProduct(missedUpdate, "Third", 3, 3));
        clock.advance(GRACE);
        reconciler.run(Mode.REPAIR);

        stores.projector.apply(new ProductEvent(missedUpdate, 2, "Second", 2, 2, false));

        assertEquals("Third", stores.queries.byId(missedUpdate).orElseThrow().name());
        assertFalse(reconciler.run(Mode.DETECT_ONLY).hasDrift());
    }

    @Test
    void oneFailedRepairDoesNotStopTheOthers() {
        stores.lose(create(missedInsert));
        stores.lose(create(healthy));
        clock.advance(GRACE);
        var brokenForOne = new ReadStore(stores.readDatabase) {
            @Override
            public boolean insertIfAbsent(ProductView view) {
                if (view.id().equals(missedInsert)) {
                    throw new IllegalStateException("Injected repair failure");
                }
                return super.insertIfAbsent(view);
            }
        };

        var entries = byProduct(reconcilerWith(brokenForOne, 100).run(Mode.REPAIR));

        assertEquals(Outcome.FAILED, entries.get(missedInsert).outcome());
        assertEquals(Outcome.REPAIRED, entries.get(healthy).outcome());
    }

    @Test
    void everyProductIsComparedOnceAcrossBatches() {
        List<UUID> ids = createDelivered(10);
        stores.lose(new UpdateProduct(ids.get(0), "Changed", 2, 2));
        stores.lose(new DeleteProduct(ids.get(5)));
        stores.lose(new UpdateProduct(ids.get(9), "Changed", 2, 2));
        clock.advance(GRACE);
        var rowsPerQuery = new ArrayList<Integer>();
        var counting = new ReadStore(stores.readDatabase) {
            @Override
            public List<ProductView> findRange(IdRange range) {
                List<ProductView> rows = super.findRange(range);
                rowsPerQuery.add(rows.size());
                return rows;
            }
        };

        DriftReport report = reconcilerWith(counting, 3).run(Mode.REPAIR);

        assertEquals(10, report.productsCompared());
        assertEquals(List.of(ids.get(0), ids.get(5), ids.get(9)), driftedIds(report));
        assertEquals(List.of(3, 3, 3, 1), rowsPerQuery);
        assertFalse(reconcilerWith(stores.readStore, 3).run(Mode.DETECT_ONLY).hasDrift());
    }

    @Test
    void emptyReadStoreIsRebuiltInBatches() {
        List<UUID> ids = createDelivered(12);
        stores.readDatabase.execute("DELETE FROM product_view");
        clock.advance(GRACE);

        DriftReport report = reconcilerWith(stores.readStore, 5).run(Mode.REPAIR);

        assertEquals(ids, driftedIds(report));
        assertTrue(report.entries().stream().allMatch(entry ->
                entry.drift().type() == DriftType.MISSED_INSERT && entry.outcome() == Outcome.REPAIRED));
        assertEquals(12, stores.queries.all().size());
    }

    @Test
    void readStoreFullOfPhantomsIsClearedInBatches() {
        createDelivered(12);
        stores.writeDatabase.execute("DELETE FROM products");

        DriftReport report = reconcilerWith(stores.readStore, 5).run(Mode.REPAIR);

        assertEquals(12, report.entries().size());
        assertTrue(report.entries().stream().allMatch(entry -> entry.drift().type() == DriftType.PHANTOM));
        assertTrue(stores.readStore.findAll().isEmpty());
    }

    /** Java and PostgreSQL disagree on the order of ids whose first or ninth byte is 0x80 or higher. */
    @Test
    void batchesFollowTheDatabaseOrderOfIds() {
        List<UUID> ids = Stream.of(
                "00000000-0000-0000-0000-000000000000",
                "10000000-0000-0000-7fff-ffffffffffff",
                "10000000-0000-0000-8000-000000000000",
                "7fffffff-ffff-ffff-ffff-ffffffffffff",
                "80000000-0000-0000-0000-000000000000",
                "ffffffff-ffff-ffff-ffff-ffffffffffff").map(UUID::fromString).toList();
        // Alternate, so that the end of a batch sometimes comes from one store and sometimes from the other.
        for (int i = 0; i < ids.size(); i++) {
            if (i % 2 == 0) {
                stores.lose(create(ids.get(i)));
            } else {
                stores.readStore.insertIfAbsent(new ProductView(ids.get(i), "Phantom", 1, 1, 1, false));
            }
        }
        clock.advance(GRACE);

        for (int batchSize = 1; batchSize <= 7; batchSize++) {
            DriftReport report = reconcilerWith(stores.readStore, batchSize).run(Mode.DETECT_ONLY);
            assertEquals(6, report.productsCompared(), "batch size " + batchSize);
            assertEquals(ids, driftedIds(report), "batch size " + batchSize);
        }
    }

    @Test
    void changesProjectedDuringARunAreNotReported() {
        List<UUID> ids = createDelivered(6);
        clock.advance(GRACE);
        // Creates, updates and projects products just before and just after each read of the read store.
        var busy = new ReadStore(stores.readDatabase) {
            private void change() {
                ids.forEach(id -> stores.deliver(new UpdateProduct(id, "Changed", 2, 2)));
                stores.deliver(create(UUID.randomUUID()));
            }

            @Override
            public List<ProductView> findRange(IdRange range) {
                change();
                List<ProductView> rows = super.findRange(range);
                change();
                return rows;
            }
        };

        assertEquals(List.of(), reconcilerWith(busy, 2).run(Mode.DETECT_ONLY).entries());
    }

    /** Returns the ids in database order. */
    private List<UUID> createDelivered(int count) {
        List<UUID> ids = Stream.generate(UUID::randomUUID).limit(count).sorted(IdRange.ID_ORDER).toList();
        ids.forEach(id -> stores.deliver(create(id)));
        return ids;
    }

    private static List<UUID> driftedIds(DriftReport report) {
        return report.entries().stream().map(entry -> entry.drift().productId()).toList();
    }

    private Reconciler reconcilerWith(ReadStore readStore, int batchSize) {
        return new Reconciler(stores.writeStore, readStore, GRACE, batchSize, clock);
    }

    private void causeEveryTypeOfDrift() {
        for (UUID id : List.of(missedUpdate, missedDelete, corrupted, ahead, healthy)) {
            stores.deliver(create(id));
        }
        stores.lose(create(missedInsert));
        stores.lose(new UpdateProduct(missedUpdate, "Changed", 2, 2));
        stores.lose(new DeleteProduct(missedDelete));
        stores.readDatabase.execute("UPDATE product_view SET price_cents = 777 WHERE id = '" + corrupted + "'");
        stores.readDatabase.execute("UPDATE product_view SET version = 9 WHERE id = '" + ahead + "'");
        stores.readStore.insertIfAbsent(new ProductView(phantom, "Phantom", 1, 1, 1, false));
        clock.advance(GRACE);
    }

    private Map<UUID, Entry> everyDriftWith(Outcome outcome) {
        return List.of(
                        new Drift(missedInsert, DriftType.MISSED_INSERT, null, 1L),
                        new Drift(missedUpdate, DriftType.MISSED_UPDATE, 1L, 2L),
                        new Drift(missedDelete, DriftType.MISSED_DELETE, 1L, 2L),
                        new Drift(corrupted, DriftType.CORRUPTED, 1L, 1L),
                        new Drift(ahead, DriftType.AHEAD, 9L, 1L),
                        new Drift(phantom, DriftType.PHANTOM, 1L, null)).stream()
                .collect(Collectors.toMap(Drift::productId, drift -> new Entry(drift, outcome)));
    }

    private static Map<UUID, Entry> byProduct(DriftReport report) {
        return report.entries().stream()
                .collect(Collectors.toMap(entry -> entry.drift().productId(), Function.identity()));
    }

    private static CreateProduct create(UUID id) {
        return new CreateProduct(id, "Original", 1, 1);
    }
}
