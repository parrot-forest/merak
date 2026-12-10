package merak.api;

import java.util.*;

/** 更新序号有序的最新状态页；同一操作后续更新可在新游标后再次出现。 */
public record GraphEvolutionPage(
        List<GraphEvolutionSnapshot> operations,
        GraphEvolutionCursor nextCursor,
        long lastSequence,
        boolean hasMore) {
    public GraphEvolutionPage {
        operations = List.copyOf(operations);
        Objects.requireNonNull(nextCursor);
        if (lastSequence < nextCursor.afterSequence() || hasMore && operations.isEmpty())
            throw new IllegalArgumentException("Invalid graph evolution page");
        long previous = 0;
        for (var row : operations) {
            if (!row.sourceAttempt().node().runId().equals(nextCursor.runId())
                    || row.sequence() <= previous
                    || row.sequence() > nextCursor.afterSequence())
                throw new IllegalArgumentException("Invalid graph evolution page ordering");
            previous = row.sequence();
        }
    }

    public Values toValues() {
        return merak.internal.JsonConfiguration.freeze(
                Values.copyOf(
                        Map.of(
                                "operations",
                                operations.stream().map(row -> row.toValues().asMap()).toList(),
                                "nextCursor",
                                Map.of(
                                        "runId",
                                        nextCursor.runId().toString(),
                                        "afterSequence",
                                        nextCursor.afterSequence()),
                                "lastSequence",
                                lastSequence,
                                "hasMore",
                                hasMore)));
    }
}
