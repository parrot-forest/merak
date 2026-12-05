package merak.external;

public record DispatchSnapshot(
        int active, int queued, int concurrency, int queueCapacity, boolean closed) {}
