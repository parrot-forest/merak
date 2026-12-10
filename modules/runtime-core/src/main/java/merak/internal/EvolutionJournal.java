package merak.internal;

import merak.api.*;
import java.util.*;

/** 有界最新状态索引；历史转换由原EventJournal保存，不在这里复制无限历史。 */
final class EvolutionJournal {
    private record Key(String scope, String operation) {}

    private record Row(GraphEvolutionSnapshot snapshot, Map<String, Object> document) {}

    private final UUID runId;
    private final int capacity;
    private final Map<Key, Long> positions = new HashMap<>();
    private final NavigableMap<Long, Row> latest = new TreeMap<>();
    private long sequence;

    static final class Image {
        private final UUID runId;
        private final long sequence;
        private final NavigableMap<Long, Row> rows;

        private Image(UUID runId, long sequence, NavigableMap<Long, Row> rows) {
            this.runId = runId;
            this.sequence = sequence;
            this.rows = Collections.unmodifiableNavigableMap(new TreeMap<>(rows));
        }

        GraphEvolutionPage page(GraphEvolutionQuery query) {
            return EvolutionJournal.page(runId, sequence, rows, query);
        }

        Values checkpoint() {
            return JsonConfiguration.freeze(
                    Values.copyOf(
                            Map.of(
                                    "formatVersion",
                                    1,
                                    "runId",
                                    runId.toString(),
                                    "sequence",
                                    sequence,
                                    "operations",
                                    rows.values().stream().map(Row::document).toList())));
        }
    }

    EvolutionJournal(UUID runId, int capacity) {
        this.runId = Objects.requireNonNull(runId);
        if (capacity < 1) throw new IllegalArgumentException("Invalid evolution capacity");
        this.capacity = capacity;
    }

    synchronized Optional<GraphEvolutionSnapshot> publish(
            AttemptIdentity source,
            EvolutionOperations.Entry entry,
            GraphEvolutionSnapshot.Phase phase,
            boolean accepted,
            long revision,
            Optional<GraphEvolutionException.Reason> reason,
            boolean resultAvailable) {
        if (!source.node().runId().equals(runId))
            throw new IllegalArgumentException("Graph evolution belongs to another run");
        if (!source.node().path().equals(entry.key().scope()))
            throw new IllegalArgumentException("Graph evolution scope changed");
        var key = new Key(source.node().path(), entry.key().operationId());
        var position = positions.get(key);
        var previous = position == null ? null : latest.get(position).snapshot();
        if (previous == null
                && (latest.size() >= capacity || phase != GraphEvolutionSnapshot.Phase.PROPOSED))
            throw new IllegalStateException("Invalid initial graph evolution publication");
        if (previous != null) {
            if (!previous.sourceAttempt().equals(source)
                    || !previous.proposalHash().equals(entry.proposalHash())
                    || !previous.policyHash().equals(entry.policyHash()))
                throw new IllegalStateException("Graph evolution publication identity changed");
            if (previous.phase() == phase) return Optional.empty();
            var allowed =
                    switch (previous.phase()) {
                        case PROPOSED ->
                                Set.of(
                                        GraphEvolutionSnapshot.Phase.VALIDATED,
                                        GraphEvolutionSnapshot.Phase.REJECTED,
                                        GraphEvolutionSnapshot.Phase.CANCELLED);
                        case VALIDATED ->
                                Set.of(
                                        GraphEvolutionSnapshot.Phase.APPLIED,
                                        GraphEvolutionSnapshot.Phase.REJECTED,
                                        GraphEvolutionSnapshot.Phase.CANCELLED);
                        case APPLIED ->
                                Set.of(
                                        GraphEvolutionSnapshot.Phase.COMPLETED,
                                        GraphEvolutionSnapshot.Phase.FAILED,
                                        GraphEvolutionSnapshot.Phase.CANCELLED);
                        default -> Set.<GraphEvolutionSnapshot.Phase>of();
                    };
            if (!allowed.contains(phase))
                throw new IllegalStateException("Invalid graph evolution publication transition");
        }
        var row =
                new GraphEvolutionSnapshot(
                        Math.incrementExact(sequence),
                        source.node().path(),
                        entry.key().operationId(),
                        entry.mode(),
                        source,
                        entry.proposalHash(),
                        entry.contentHash(),
                        entry.policyHash(),
                        phase,
                        accepted,
                        revision,
                        reason,
                        resultAvailable);
        var document = row.toValues().asMap();
        ExpansionValues.bytes(document, 1_048_320);
        if (position != null) latest.remove(position);
        sequence = row.sequence();
        positions.put(key, sequence);
        latest.put(sequence, new Row(row, document));
        return Optional.of(row);
    }

    synchronized GraphEvolutionPage page(GraphEvolutionQuery query) {
        return page(runId, sequence, latest, query);
    }

    synchronized Image snapshot() {
        return new Image(runId, sequence, latest);
    }

    static EvolutionJournal restore(
            UUID runId,
            long ownerEpoch,
            Values checkpoint,
            int capacity,
            EvolutionOperations operations) {
        return restore(runId, ownerEpoch - 1, ownerEpoch, checkpoint, capacity, operations);
    }

    static EvolutionJournal restore(
            UUID runId,
            long savedOwnerEpoch,
            long ownerEpoch,
            Values checkpoint,
            int capacity,
            EvolutionOperations operations) {
        try {
            var data = JsonConfiguration.freeze(checkpoint);
            CheckpointValues.fields(data, "formatVersion", "runId", "sequence", "operations");
            if (CheckpointValues.number(data, "formatVersion") != 1
                    || !runId.toString().equals(CheckpointValues.text(data, "runId")))
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
            var rows = CheckpointValues.list(data, "operations");
            var restored = new EvolutionJournal(runId, capacity);
            long sequence = CheckpointValues.number(data, "sequence");
            if (savedOwnerEpoch < 0
                    || ownerEpoch <= savedOwnerEpoch
                    || rows.size() != operations.size()
                    || rows.size() > capacity
                    || sequence < rows.size()
                    || sequence > 4L * rows.size())
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            long previous = 0;
            for (var raw : rows) {
                var row = CheckpointValues.object(raw);
                CheckpointValues.fields(
                        row,
                        "sequence",
                        "scope",
                        "operationId",
                        "mode",
                        "sourceAttempt",
                        "proposalHash",
                        "contentHash",
                        "policyHash",
                        "phase",
                        "accepted",
                        "topologyRevision",
                        "reason",
                        "resultAvailable");
                var source = CheckpointValues.attempt(CheckpointValues.get(row, "sourceAttempt"));
                String scope = CheckpointValues.text(row, "scope"),
                        operationId = CheckpointValues.text(row, "operationId");
                var entry =
                        operations
                                .find(scope, operationId)
                                .orElseThrow(
                                        () ->
                                                CheckpointValues.invalid(
                                                        InvalidCheckpointException.Reason
                                                                .IDENTITY));
                var reasons = CheckpointValues.list(row, "reason");
                if (reasons.size() > 1)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
                var reason =
                        reasons.isEmpty()
                                ? Optional.<GraphEvolutionException.Reason>empty()
                                : Optional.of(
                                        GraphEvolutionException.Reason.valueOf(
                                                (String) reasons.get(0)));
                var savedSource = source;
                if (source.ownerEpoch() > savedOwnerEpoch
                        || !(entry.terminal() ? source : CheckpointValues.owned(source, ownerEpoch))
                                .equals(entry.source()))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                source = entry.source();
                var snapshot =
                        new GraphEvolutionSnapshot(
                                CheckpointValues.number(row, "sequence"),
                                scope,
                                operationId,
                                GraphEvolutionMode.valueOf(CheckpointValues.text(row, "mode")),
                                source,
                                CheckpointValues.text(row, "proposalHash"),
                                CheckpointValues.text(row, "contentHash"),
                                CheckpointValues.text(row, "policyHash"),
                                GraphEvolutionSnapshot.Phase.valueOf(
                                        CheckpointValues.text(row, "phase")),
                                CheckpointValues.flag(row, "accepted"),
                                CheckpointValues.number(row, "topologyRevision"),
                                reason,
                                CheckpointValues.flag(row, "resultAvailable"));
                if (!savedSource.node().runId().equals(runId)
                        || snapshot.sequence() <= previous
                        || snapshot.sequence() > sequence
                        || !snapshot.proposalHash().equals(entry.proposalHash())
                        || !snapshot.contentHash().equals(entry.contentHash())
                        || !snapshot.policyHash().equals(entry.policyHash())
                        || snapshot.mode() != entry.mode()
                        || snapshot.accepted() != entry.accepted()
                        || snapshot.resultAvailable() != (entry.receipt() != null)
                        || !snapshot.reason().equals(entry.failureReason())
                        || !phaseMatches(snapshot.phase(), entry.state())
                        || snapshot.phase() == GraphEvolutionSnapshot.Phase.CANCELLED
                                && !snapshot.reason()
                                        .equals(
                                                Optional.of(
                                                        GraphEvolutionException.Reason.CANCELLED)))
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
                var key = new Key(scope, operationId);
                if (restored.positions.put(key, snapshot.sequence()) != null)
                    throw CheckpointValues.invalid(InvalidCheckpointException.Reason.IDENTITY);
                var document = snapshot.toValues().asMap();
                ExpansionValues.bytes(document, 1_048_320);
                restored.latest.put(snapshot.sequence(), new Row(snapshot, document));
                previous = snapshot.sequence();
            }
            if (previous != sequence)
                throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
            restored.sequence = sequence;
            return restored;
        } catch (InvalidCheckpointException failure) {
            throw failure;
        } catch (IllegalArgumentException
                | IllegalStateException
                | NullPointerException
                | ClassCastException
                | NoSuchElementException failure) {
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        }
    }

    private static boolean phaseMatches(
            GraphEvolutionSnapshot.Phase phase, EvolutionOperations.State state) {
        return switch (phase) {
            case PROPOSED, VALIDATED -> state == EvolutionOperations.State.VALIDATING;
            case APPLIED -> state == EvolutionOperations.State.ACCEPTED;
            case COMPLETED -> state == EvolutionOperations.State.COMPLETED;
            case REJECTED, FAILED, CANCELLED -> state == EvolutionOperations.State.FAILED;
        };
    }

    private static GraphEvolutionPage page(
            UUID runId, long sequence, NavigableMap<Long, Row> latest, GraphEvolutionQuery query) {
        if (!query.cursor().runId().equals(runId) || query.cursor().afterSequence() > sequence)
            throw new IllegalArgumentException("Invalid graph evolution cursor");
        var selected = new ArrayList<GraphEvolutionSnapshot>();
        var documents = new ArrayList<Map<String, Object>>();
        long after = query.cursor().afterSequence();
        var candidates = latest.tailMap(after, false);
        int size = candidates.size();
        for (var row : candidates.values()) {
            if (selected.size() == query.limit()) break;
            selected.add(row.snapshot());
            documents.add(row.document());
            try {
                ExpansionValues.bytes(
                        pageDocument(
                                runId,
                                sequence,
                                documents,
                                row.snapshot().sequence(),
                                selected.size() < size),
                        query.maxBytes());
            } catch (IllegalArgumentException tooLarge) {
                selected.remove(selected.size() - 1);
                documents.remove(documents.size() - 1);
                if (selected.isEmpty())
                    throw new IllegalArgumentException(
                            "Graph evolution page budget is below the next record size");
                break;
            }
            after = row.snapshot().sequence();
        }
        var result =
                new GraphEvolutionPage(
                        selected,
                        new GraphEvolutionCursor(runId, after),
                        sequence,
                        selected.size() < size);
        ExpansionValues.bytes(result.toValues().asMap(), query.maxBytes());
        return result;
    }

    private static Map<String, Object> pageDocument(
            UUID runId, long sequence, List<Map<String, Object>> rows, long after, boolean more) {
        return Map.of(
                "operations",
                rows,
                "nextCursor",
                Map.of("runId", runId.toString(), "afterSequence", after),
                "lastSequence",
                sequence,
                "hasMore",
                more);
    }
}
