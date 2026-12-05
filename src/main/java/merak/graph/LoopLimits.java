package merak.graph;

/** 显式循环硬上限；maxNodes计直接轮次模板，所有后代仍受原全局累计节点限额。 */
public record LoopLimits(
        int maxIterations,
        int maxNodes,
        int maxDepth,
        int maxStateBytes,
        int maxHistoryEntries,
        int maxHistoryBytes,
        int maxOutputBytes) {
    public LoopLimits {
        if (maxIterations < 1
                || maxNodes < 1
                || maxDepth < 1
                || maxStateBytes < 1
                || maxHistoryEntries < 0
                || maxHistoryBytes < 1
                || maxOutputBytes < 1) throw new IllegalArgumentException("Invalid loop limits");
    }

    public static LoopLimits defaults() {
        return new LoopLimits(100, 10000, 8, 1048576, 32, 1048576, 1048576);
    }
}
