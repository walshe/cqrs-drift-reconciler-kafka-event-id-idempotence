package example.cqrs.reconcile;

import java.util.List;
import java.util.UUID;

/** The result of one reconciliation run. */
public record DriftReport(int eventsCompared, List<Entry> entries) {

    public enum Outcome {
        /** Found, but repair was not requested. */
        DETECTED,
        REPAIRED,
        /** Already put right by someone else, normally because the event arrived after all. */
        SKIPPED,
        FAILED
    }

    public record Entry(Drift drift, Outcome outcome) {
    }

    /**
     * A discrepancy as observed.
     *
     * @param id        the event id, or the product id for {@link DriftType#WRONG_TOTAL}
     * @param productId the product whose total is affected
     * @param detail    the difference, for people to read
     */
    public record Drift(DriftType type, UUID id, UUID productId, String detail) {
    }

    public boolean hasDrift() {
        return !entries.isEmpty();
    }
}
