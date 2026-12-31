package example.cqrs.reconcile;

/** The ways a read row can disagree with the write store. */
public enum DriftType {
    /** The write store has the product; the read store has no row. */
    MISSED_INSERT,
    /** The read row is older than a live product. */
    MISSED_UPDATE,
    /** The read row is older than a deletion. */
    MISSED_DELETE,
    /** The versions match but the contents do not. */
    CORRUPTED,
    /** The read row claims a version the write store has not reached. */
    AHEAD,
    /** The read store has a row for a product the write store has never held. */
    PHANTOM
}
