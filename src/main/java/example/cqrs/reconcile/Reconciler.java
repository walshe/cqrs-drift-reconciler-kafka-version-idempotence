package example.cqrs.reconcile;

import example.cqrs.IdRange;
import example.cqrs.command.Product;
import example.cqrs.command.WriteStore;
import example.cqrs.query.ProductView;
import example.cqrs.query.ReadStore;
import example.cqrs.reconcile.DriftReport.Drift;
import example.cqrs.reconcile.DriftReport.Entry;
import example.cqrs.reconcile.DriftReport.Outcome;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds and repairs differences between the stores. It compares actual state rather than events, so
 * it catches drift whatever the cause. The write store is always right and is never modified.
 */
public final class Reconciler {

    public enum Mode { DETECT_ONLY, REPAIR }

    private static final Logger LOG = LoggerFactory.getLogger(Reconciler.class);

    private final WriteStore writeStore;
    private final ReadStore readStore;
    private final Duration gracePeriod;
    private final int batchSize;
    private final Clock clock;

    public Reconciler(WriteStore writeStore, ReadStore readStore, Duration gracePeriod, int batchSize, Clock clock) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batch size must be positive");
        }
        this.writeStore = writeStore;
        this.readStore = readStore;
        this.gracePeriod = gracePeriod;
        this.batchSize = batchSize;
        this.clock = clock;
    }

    /** Walks through all ids in batches, so memory use depends on the batch size and the amount of drift. */
    public DriftReport run(Mode mode) {
        Instant graceCutoff = clock.instant().minus(gracePeriod);
        List<Entry> entries = new ArrayList<>();
        int compared = 0;
        UUID cursor = null;
        do {
            var range = new IdRange(cursor, endOfBatch(cursor));
            Comparison comparison = compare(range, graceCutoff);
            compared += comparison.products();
            for (Drift drift : comparison.drifts()) {
                entries.add(new Entry(drift, mode == Mode.REPAIR ? repair(drift) : Outcome.DETECTED));
            }
            cursor = range.upTo();
        } while (cursor != null);
        return new DriftReport(compared, entries);
    }

    /**
     * The last id of the next batch, or null if the rest fits in one. Taking the lower bound of the two
     * stores limits the rows read from both, even if one is empty or full of phantoms.
     */
    private UUID endOfBatch(UUID cursor) {
        return Stream.of(readStore.nthIdAfter(cursor, batchSize), writeStore.nthIdAfter(cursor, batchSize))
                .flatMap(Optional::stream)
                .min(IdRange.ID_ORDER)
                .orElse(null);
    }

    private record Comparison(int products, List<Drift> drifts) {
    }

    private Comparison compare(IdRange range, Instant graceCutoff) {
        // Order matters: read store first. Read rows come from committed writes, so the later write query
        // must include each of them at the same or a newer version. The reverse order would report false
        // PHANTOM and AHEAD drift for anything projected between the queries.
        Map<UUID, ProductView> views = readStore.findRange(range).stream()
                .collect(Collectors.toMap(ProductView::id, Function.identity()));
        Map<UUID, Product> products = writeStore.findRange(range).stream()
                .collect(Collectors.toMap(Product::id, Function.identity()));

        var ids = new TreeSet<>(IdRange.ID_ORDER);
        ids.addAll(products.keySet());
        ids.addAll(views.keySet());

        List<Drift> drifts = new ArrayList<>();
        for (UUID id : ids) {
            Product product = products.get(id);
            ProductView view = views.get(id);
            classify(product, view)
                    .filter(type -> !mayStillBeInFlight(type, product, graceCutoff))
                    .ifPresent(type -> drifts.add(new Drift(id, type,
                            view == null ? null : view.version(),
                            product == null ? null : product.version())));
        }
        return new Comparison(ids.size(), drifts);
    }

    private static Optional<DriftType> classify(Product product, ProductView view) {
        if (product == null) {
            return Optional.of(DriftType.PHANTOM);
        }
        if (view == null) {
            return Optional.of(DriftType.MISSED_INSERT);
        }
        if (view.version() < product.version()) {
            return Optional.of(product.deleted() ? DriftType.MISSED_DELETE : DriftType.MISSED_UPDATE);
        }
        if (view.version() > product.version()) {
            return Optional.of(DriftType.AHEAD);
        }
        return view.equals(toView(product)) ? Optional.empty() : Optional.of(DriftType.CORRUPTED);
    }

    /** Only a missing change can be explained by normal delay; the other types are always wrong. */
    private static boolean mayStillBeInFlight(DriftType type, Product product, Instant graceCutoff) {
        return switch (type) {
            case MISSED_INSERT, MISSED_UPDATE, MISSED_DELETE -> product.updatedAt().isAfter(graceCutoff);
            case CORRUPTED, AHEAD, PHANTOM -> false;
        };
    }

    /**
     * Writes the current truth, but only if the read row is still at the observed version. If the
     * projector has changed it since, nothing happens and the next run looks again.
     */
    Outcome repair(Drift drift) {
        try {
            Optional<ProductView> truth = writeStore.find(drift.productId()).map(Reconciler::toView);
            boolean applied;
            if (truth.isEmpty()) {
                applied = readStore.deleteIfAtVersion(drift.productId(), drift.readVersion());
            } else if (drift.readVersion() == null) {
                applied = readStore.insertIfAbsent(truth.get());
            } else {
                applied = readStore.replaceIfAtVersion(truth.get(), drift.readVersion());
            }
            return applied ? Outcome.REPAIRED : Outcome.SKIPPED;
        } catch (RuntimeException e) {
            LOG.warn("Could not repair product {}: {}", drift.productId(), e.getMessage());
            return Outcome.FAILED;
        }
    }

    private static ProductView toView(Product product) {
        return new ProductView(product.id(), product.name(), product.priceCents(), product.quantity(),
                product.version(), product.deleted());
    }
}
