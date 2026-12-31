package example.cqrs;

import example.cqrs.command.ProductCommand.CreateProduct;
import example.cqrs.command.ProductCommand.DeleteProduct;
import example.cqrs.command.ProductCommand.UpdateProduct;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.Reconciler;
import example.cqrs.reconcile.Reconciler.Mode;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.common.KafkaException;

/** Makes the stores drift apart in four realistic ways and shows the reconciler putting it right. */
final class Demo {

    private final Application app;
    private final PrintStream out;
    private final Duration timeout;
    /** Has no grace period, so it reports every difference that exists right now. */
    private final Reconciler strictCheck;

    /** Products of this run. The databases may hold others from earlier runs, which are not printed. */
    private final Map<UUID, String> products = new LinkedHashMap<>();
    private final UUID keyboard = addProduct("Keyboard");
    private final UUID mouse = addProduct("Mouse");

    Demo(Application app, PrintStream out, Duration timeout) {
        this.app = app;
        this.out = out;
        this.timeout = timeout;
        this.strictCheck = new Reconciler(app.writeStore, app.readStore, Duration.ZERO,
                app.settings.reconcileBatchSize(), Clock.systemUTC());
    }

    /** Returns the process exit status: 0 if the stores match at the end, otherwise 1. */
    int run() throws InterruptedException {
        normalFlow();
        stoppedConsumer();
        skippedOffsets();
        deadLetteredUpdate();
        manualEdit();
        return finalCheck();
    }

    private void normalFlow() throws InterruptedException {
        heading("1. Normal flow: outbox -> Kafka -> read store");
        app.startConsumer();
        app.commands.handle(new CreateProduct(keyboard, "Keyboard", 4999, 10));
        app.commands.handle(new CreateProduct(mouse, "Mouse", 1999, 25));
        show("Created two products; the relay has not run yet:");
        publish();
        waitForConsumer();
        show("After the relay and the consumer:");
    }

    private void stoppedConsumer() throws InterruptedException {
        heading("2. The consumer is stopped while a price changes");
        app.stopConsumer();
        app.commands.handle(new UpdateProduct(keyboard, "Keyboard", 3999, 10));
        publish();
        show("The event is waiting in Kafka, but nobody is reading:");
        reconcile();
        app.startConsumer();
        waitForConsumer();
        show("The consumer is back and has read the late event, which changed nothing:");
    }

    private void skippedOffsets() throws InterruptedException {
        heading("3. The consumer's offsets are moved past a deletion");
        app.stopConsumer();
        app.commands.handle(new DeleteProduct(mouse));
        publish();
        skipToEnd();
        app.startConsumer();
        waitForConsumer();
        show("The consumer is running and up to date, but never saw the deletion:");
        reconcile();
    }

    private void deadLetteredUpdate() throws InterruptedException {
        heading("4. An update cannot be processed and goes to the dead-letter topic");
        long before = app.topics.deadLetterCount();
        app.projection.failFor(keyboard);
        app.commands.handle(new UpdateProduct(keyboard, "Keyboard", 3999, 7));
        publish();
        waitUntil("the event is dead-lettered", () -> app.topics.deadLetterCount() > before);
        waitForConsumer();
        app.projection.failFor(null);
        show("The consumer gave up on the event and moved on:");
        reconcile();
    }

    private void manualEdit() throws InterruptedException {
        heading("5. Someone edits the read database; background workers notice");
        app.readDatabase.execute("UPDATE product_view SET price_cents = 1 WHERE id = '" + keyboard + "'");
        show("After the edit:");
        try (var workers = new BackgroundWorkers(app.relay, Duration.ofMillis(100),
                app.reconciler, Duration.ofMillis(200), this::printReport)) {
            // If this times out, the final check reports what is still wrong.
            poll(() -> !strictCheck.run(Mode.DETECT_ONLY).hasDrift());
        }
        show("After the background run:");
    }

    private int finalCheck() {
        heading("Final check");
        DriftReport report = strictCheck.run(Mode.DETECT_ONLY);
        if (report.hasDrift()) {
            printReport(report);
            out.println("FAILED: the stores still differ.");
            return 1;
        }
        out.println("OK: the stores match (" + report.productsCompared() + " products compared, "
                + "including deleted ones and earlier runs).");
        return 0;
    }

    private void reconcile() throws InterruptedException {
        Thread.sleep(app.settings.gracePeriod().plusMillis(50)); // until then it could be normal delay
        printReport(app.reconciler.run(Mode.REPAIR));
        show("After reconciliation:");
    }

    private void publish() throws InterruptedException {
        waitUntil("all events are published", () -> {
            app.relay.runOnce();
            return app.writeStore.pendingEvents(1).isEmpty();
        });
    }

    private void waitForConsumer() throws InterruptedException {
        waitUntil("the consumer has caught up", app.topics::consumerHasCaughtUp);
    }

    private void skipToEnd() throws InterruptedException {
        waitUntil("the offsets can be moved", () -> {
            try {
                app.topics.skipToEnd();
                return true;
            } catch (KafkaException e) {
                return false; // a consumer from an interrupted run may still count as a member for a while
            }
        });
    }

    private void waitUntil(String description, BooleanSupplier condition) throws InterruptedException {
        if (!poll(condition)) {
            throw new IllegalStateException("Timed out waiting until " + description);
        }
    }

    private boolean poll(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                return false;
            }
            Thread.sleep(50);
        }
        return true;
    }

    private UUID addProduct(String name) {
        UUID id = UUID.randomUUID();
        products.put(id, name);
        return id;
    }

    private void heading(String text) {
        out.println();
        out.println("=== " + text + " ===");
    }

    private void show(String description) {
        out.println(description);
        out.println("  write store:");
        for (UUID id : products.keySet()) {
            app.writeStore.find(id).ifPresent(p ->
                    printRow(p.name(), p.priceCents(), p.quantity(), p.version(), p.deleted()));
        }
        out.println("  read store:");
        boolean empty = true;
        for (UUID id : products.keySet()) {
            var view = app.readStore.find(id);
            view.ifPresent(v -> printRow(v.name(), v.priceCents(), v.quantity(), v.version(), v.deleted()));
            empty &= view.isEmpty();
        }
        if (empty) {
            out.println("    (empty)");
        }
    }

    private void printRow(String name, long priceCents, int quantity, long version, boolean deleted) {
        out.printf("    %-10s $%d.%02d  qty %-3d v%d%s%n", name, priceCents / 100, priceCents % 100,
                quantity, version, deleted ? "  (deleted)" : "");
    }

    private void printReport(DriftReport report) {
        for (DriftReport.Entry entry : report.entries()) {
            var drift = entry.drift();
            out.printf("  >> reconciler: %s %s, read %s, write %s -> %s%n",
                    products.getOrDefault(drift.productId(), "earlier product " + drift.productId()), drift.type(),
                    version(drift.readVersion()), version(drift.writeVersion()), entry.outcome());
        }
    }

    private static String version(Long version) {
        return version == null ? "missing" : "v" + version;
    }
}
