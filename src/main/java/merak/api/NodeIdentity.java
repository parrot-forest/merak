package merak.api;

import java.util.Objects;
import java.util.UUID;

/** 节点实例身份；path是逻辑运行路径，iteration为轮次，不是文件系统路径。 */
public record NodeIdentity(
        UUID runId, String path, String nodeId, long iteration, long generation) {
    public NodeIdentity(UUID runId, String path, String nodeId, long iteration) {
        this(runId, path, nodeId, iteration, 0);
    }

    public NodeIdentity {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(nodeId, "nodeId");
        if (path.isBlank() || nodeId.isBlank() || iteration < 0 || generation < 0)
            throw new IllegalArgumentException("Invalid node instance identity");
    }

    public static NodeIdentity root(UUID runId, String nodeId) {
        return new NodeIdentity(runId, "/", nodeId, 0);
    }
}
