package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.DriftType;
import java.time.Clock;
import java.time.Duration;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class BackgroundWorkersTest {

    private static final Duration INTERVAL = Duration.ofMillis(20);

    private final UUID id = UUID.randomUUID();
    private final Queue<DriftReport> reports = new ConcurrentLinkedQueue<>();

    @Test
    void eventThatIsNeverProjectedIsCorrectedAutomatically() throws Exception {
        try (var app = new Application(TestInfrastructure.newSettings(Duration.ofMillis(200), 100), Clock.systemUTC());
             var workers = start(app)) {
            app.projection.failFor(id);
            app.startConsumer();
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));

            Await.until("the product is visible and reported",
                    () -> app.queries.byId(id).isPresent() && !reports.isEmpty());

            assertEquals(DriftType.MISSED_INSERT, reports.element().entries().getFirst().drift().type());
            Await.until("the event is dead-lettered", () -> app.topics.deadLetterCount() == 1);
        }
    }

    @Test
    void workersKeepRunningAfterErrors() throws Exception {
        var failedRuns = new AtomicInteger();
        // The first runs throw out of the reconciler itself, as when the read store is offline.
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC(),
                database -> new ReadStore(database) {
                    @Override
                    public Optional<UUID> nthIdAfter(UUID after, int n) {
                        if (failedRuns.get() < 3) {
                            failedRuns.incrementAndGet();
                            throw new IllegalStateException("Injected read store outage");
                        }
                        return super.nthIdAfter(after, n);
                    }
                })) {
            app.commands.handle(new CreateProduct(id, "Lamp", 1000, 5));

            try (var workers = start(app)) { // no consumer, so only the reconciler can add the product
                Await.until("the product is visible", () -> app.queries.byId(id).isPresent());
            }
            assertEquals(3, failedRuns.get());
        }
    }

    private BackgroundWorkers start(Application app) {
        return new BackgroundWorkers(app.relay, INTERVAL, app.reconciler, INTERVAL, reports::add);
    }
}
