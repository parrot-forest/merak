package merak.api;

import java.util.Map;

/** 外部操作额度独立于本地续跑登记；abandoned表示关闭时无法确认已停止。 */
public record AsyncOperationStatistics(int capacity, int inFlight, int cancellationPending,
                                       Map<String, Integer> categoryLimits, Map<String, Integer> inFlightByCategory,
                                       long accepted, long rejected, long completed, long cancellationAcknowledged,
                                       long abandoned, boolean closed) {
    public AsyncOperationStatistics {
        categoryLimits = Map.copyOf(categoryLimits); inFlightByCategory = Map.copyOf(inFlightByCategory);
    }
    public static AsyncOperationStatistics empty() {
        return new AsyncOperationStatistics(0, 0, 0, Map.of(), Map.of(), 0, 0, 0, 0, 0, false);
    }
}
