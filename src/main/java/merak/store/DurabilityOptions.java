package merak.store;

import merak.graph.GraphRegistry;
import java.time.Duration;
import java.util.Objects;

/** Borrowed store and graph registry; only the bounded I/O executor belongs to the engine. */
public record DurabilityOptions(
        RunStore store,
        GraphRegistry graphs,
        int threads,
        int queueCapacity,
        int maxBufferedMessages,
        int maxEventsPerCommit,
        Duration operationTimeout) {
    public DurabilityOptions {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(graphs, "graphs");
        if (threads < 1
                || threads > 64
                || queueCapacity < 1
                || queueCapacity > 65536
                || maxBufferedMessages < 1
                || maxBufferedMessages > 65536
                || maxEventsPerCommit < 1
                || maxEventsPerCommit > 4096
                || merak.internal.Durations.checkedNanos(operationTimeout) == 0)
            throw new IllegalArgumentException("Invalid durability limits");
    }

    public static DurabilityOptions using(RunStore store, GraphRegistry graphs) {
        return new DurabilityOptions(store, graphs, 2, 1024, 256, 128, Duration.ofSeconds(10));
    }

    @Override
    public String toString() {
        return "DurabilityOptions{threads="
                + threads
                + ", queueCapacity="
                + queueCapacity
                + ", maxBufferedMessages="
                + maxBufferedMessages
                + ", maxEventsPerCommit="
                + maxEventsPerCommit
                + "}";
    }
}
