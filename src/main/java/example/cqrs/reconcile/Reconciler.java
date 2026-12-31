package example.cqrs.reconcile;

import example.cqrs.IdRange;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ReadStore;
import example.cqrs.query.ReadStore.TotalCheck;
import example.cqrs.reconcile.DriftReport.Drift;
import example.cqrs.reconcile.DriftReport.Entry;
import example.cqrs.reconcile.DriftReport.Outcome;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Finds and repairs differences between the stores: first event by event, then total by total. The write
 * store is always right and is never modified.
 *
 * <p>A missed event is replayed under its original id. Writing the correct total instead would look
 * simpler, but the event may still be in Kafka and would then be added on top.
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

    /** Works in batches, so memory use depends on the batch size and the amount of drift. */
    public DriftReport run(Mode mode) {
        List<Entry> entries = new ArrayList<>();
        int compared = reconcileEvents(mode, entries);
        // Second, because repairing an event also corrects its total.
        reconcileTotals(mode, entries);
        return new DriftReport(compared, entries);
    }

    private int reconcileEvents(Mode mode, List<Entry> entries) {
        Instant graceCutoff = clock.instant().minus(gracePeriod);
        int compared = 0;
        UUID cursor = null;
        do {
            var range = new IdRange(cursor, endOfBatch(cursor));
            Comparison comparison = compare(range, graceCutoff);
            compared += comparison.events();
            comparison.drifts().forEach(drift -> entries.add(handle(drift, mode)));
            cursor = range.upTo();
        } while (cursor != null);
        return compared;
    }

    /**
     * The last event id of the next batch, or null if the rest fits in one. Taking the lower bound of the
     * two stores limits the rows read from both, even if one is empty or full of unknown events.
     */
    private UUID endOfBatch(UUID cursor) {
        return Stream.of(readStore.nthEventIdAfter(cursor, batchSize), writeStore.nthEventIdAfter(cursor, batchSize))
                .flatMap(Optional::stream)
                .min(IdRange.ID_ORDER)
                .orElse(null);
    }

    private record Comparison(int events, List<Drift> drifts) {
    }

    private Comparison compare(IdRange range, Instant graceCutoff) {
        // Order matters: read store first. Processed events come from committed movements, so the later
        // ledger query must include each of them. The reverse order would report false UNKNOWN_EVENT drift
        // for anything projected between the queries.
        Map<UUID, ProductEvent> processed = readStore.findEvents(range).stream()
                .collect(Collectors.toMap(ProductEvent::eventId, Function.identity()));
        Map<UUID, OutboxEntry> ledger = writeStore.findEvents(range).stream()
                .collect(Collectors.toMap(entry -> entry.event().eventId(), Function.identity()));

        var ids = new TreeSet<>(IdRange.ID_ORDER);
        ids.addAll(ledger.keySet());
        ids.addAll(processed.keySet());

        List<Drift> drifts = new ArrayList<>();
        for (UUID id : ids) {
            classify(ledger.get(id), processed.get(id), graceCutoff).ifPresent(drifts::add);
        }
        return new Comparison(ids.size(), drifts);
    }

    private static Optional<Drift> classify(OutboxEntry entry, ProductEvent processed, Instant graceCutoff) {
        if (entry == null) {
            return Optional.of(new Drift(DriftType.UNKNOWN_EVENT, processed.eventId(), processed.productId(),
                    "%+d is not in the ledger".formatted(processed.delta())));
        }
        ProductEvent truth = entry.event();
        if (processed == null) {
            if (entry.createdAt().isAfter(graceCutoff)) {
                return Optional.empty(); // probably still on its way
            }
            return Optional.of(new Drift(DriftType.MISSED_EVENT, truth.eventId(), truth.productId(),
                    "%+d was not processed".formatted(truth.delta())));
        }
        if (!processed.equals(truth)) {
            return Optional.of(new Drift(DriftType.ALTERED_EVENT, truth.eventId(), truth.productId(),
                    "%+d was processed as %+d%s".formatted(truth.delta(), processed.delta(),
                            processed.productId().equals(truth.productId())
                                    ? "" : " of product " + processed.productId())));
        }
        return Optional.empty();
    }

    /** Needs only the read store, because the events have just been compared with the ledger. */
    private void reconcileTotals(Mode mode, List<Entry> entries) {
        UUID cursor = null;
        List<TotalCheck> batch;
        do {
            batch = readStore.checkTotals(cursor, batchSize);
            for (TotalCheck check : batch) {
                if (!Objects.equals(check.total(), check.sumOfEvents())) {
                    entries.add(handle(new Drift(DriftType.WRONG_TOTAL, check.productId(), check.productId(),
                            "total is " + orNone(check.total()) + ", events add up to "
                                    + orNone(check.sumOfEvents())), mode));
                }
                cursor = check.productId();
            }
        } while (batch.size() == batchSize);
    }

    private static String orNone(Long value) {
        return value == null ? "none" : value.toString();
    }

    private Entry handle(Drift drift, Mode mode) {
        return new Entry(drift, mode == Mode.REPAIR ? repair(drift) : Outcome.DETECTED);
    }

    /** Safe at any later time: each repair checks the current state again inside its own transaction. */
    Outcome repair(Drift drift) {
        try {
            boolean applied = switch (drift.type()) {
                case MISSED_EVENT -> readStore.apply(truth(drift));
                case ALTERED_EVENT -> readStore.correctEvent(truth(drift));
                case UNKNOWN_EVENT -> readStore.removeEvent(drift.id());
                case WRONG_TOTAL -> readStore.rebuildTotal(drift.id());
            };
            return applied ? Outcome.REPAIRED : Outcome.SKIPPED;
        } catch (RuntimeException e) {
            LOG.warn("Could not repair {} {}: {}", drift.type(), drift.id(), e.getMessage());
            return Outcome.FAILED;
        }
    }

    private ProductEvent truth(Drift drift) {
        return writeStore.findEvent(drift.id()).orElseThrow().event();
    }
}
