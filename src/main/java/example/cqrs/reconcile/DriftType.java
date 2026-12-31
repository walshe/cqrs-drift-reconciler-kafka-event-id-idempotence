package example.cqrs.reconcile;

/** The ways the read store can disagree with the ledger, or with itself. */
public enum DriftType {
    /** In the ledger, but not processed. */
    MISSED_EVENT,
    /** Processed, but the ledger has never held it. */
    UNKNOWN_EVENT,
    /** Processed with a different product or change than the ledger has. */
    ALTERED_EVENT,
    /** A total differs from the sum of its processed events. */
    WRONG_TOTAL
}
