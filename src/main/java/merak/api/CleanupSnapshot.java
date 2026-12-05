package merak.api;

import java.util.List;

/** 独立于owner状态事件的收尾历史；旧项被覆盖时累计dropped，已返回快照不变。 */
public record CleanupSnapshot(
        int capacity, long recorded, long dropped, List<CleanupDiagnostic> diagnostics) {
    public CleanupSnapshot {
        diagnostics = List.copyOf(diagnostics);
        if (capacity < 0
                || recorded < 0
                || dropped < 0
                || dropped > recorded
                || diagnostics.size() > capacity)
            throw new IllegalArgumentException("Invalid cleanup diagnostic counters");
    }

    public static CleanupSnapshot empty() {
        return new CleanupSnapshot(0, 0, 0, List.of());
    }
}
