package example.cqrs;

import example.cqrs.messaging.OutboxRelay;
import example.cqrs.reconcile.DriftReport;
import example.cqrs.reconcile.Reconciler;
import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Runs the relay and the reconciler periodically until closed. The consumer has its own thread. */
public final class BackgroundWorkers implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(BackgroundWorkers.class);

    private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(2);

    /** @param onDrift receives each report that contains drift; a real system would raise an alert */
    public BackgroundWorkers(OutboxRelay relay, Duration relayInterval,
                             Reconciler reconciler, Duration reconcileInterval,
                             Consumer<DriftReport> onDrift) {
        schedule("relay", relayInterval, relay::runOnce);
        schedule("reconciler", reconcileInterval, () -> {
            DriftReport report = reconciler.run(Reconciler.Mode.REPAIR);
            if (report.hasDrift()) {
                onDrift.accept(report);
            }
        });
    }

    private void schedule(String name, Duration interval, Runnable task) {
        Runnable guarded = () -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                // An exception that escaped would silently cancel all later runs.
                LOG.warn("The {} run failed and will be retried: {}", name, e.getMessage());
            }
        };
        executor.scheduleWithFixedDelay(guarded, interval.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    @Override
    public void close() {
        executor.shutdown();
        try {
            // Long enough for the relay to time out if Kafka is down.
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
                executor.awaitTermination(5, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
