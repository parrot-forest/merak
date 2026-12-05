package merak.graph;

/** 有限展开的单批上限；累计节点数与实际Actor并发仍受引擎全局额度约束。 */
public record FanOutLimits(
        int maxChildren,
        int maxNodes,
        int maxDepth,
        int maxConcurrency,
        int maxInputBytes,
        int maxOutputBytes) {
    public FanOutLimits {
        if (maxChildren < 0
                || maxNodes < 0
                || maxDepth < 1
                || maxConcurrency < 1
                || maxInputBytes < 2
                || maxOutputBytes < 2) throw new IllegalArgumentException("Invalid fan-out limits");
    }

    public static FanOutLimits defaults() {
        return new FanOutLimits(1024, 10000, 16, 32, 1048576, 1048576);
    }
}
