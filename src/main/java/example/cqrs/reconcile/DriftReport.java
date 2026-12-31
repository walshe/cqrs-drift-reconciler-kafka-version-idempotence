package example.cqrs.reconcile;

import java.util.List;
import java.util.UUID;

/** The result of one reconciliation run. */
public record DriftReport(int productsCompared, List<Entry> entries) {

    public enum Outcome {
        /** Found, but repair was not requested. */
        DETECTED,
        REPAIRED,
        /** The read row changed after detection, so it was left for the next run. */
        SKIPPED,
        FAILED
    }

    public record Entry(Drift drift, Outcome outcome) {
    }

    /** A discrepancy as observed. A version is null where that store had no row. */
    public record Drift(UUID productId, DriftType type, Long readVersion, Long writeVersion) {
    }

    public boolean hasDrift() {
        return !entries.isEmpty();
    }
}
