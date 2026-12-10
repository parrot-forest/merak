package merak.api;

import java.util.Objects;
import java.util.UUID;

/** 绑定运行的操作更新游标；序号独立于节点协议修订和RunEvent序号。 */
public record GraphEvolutionCursor(UUID runId, long afterSequence) {
    public GraphEvolutionCursor {
        Objects.requireNonNull(runId);
        if (afterSequence < 0)
            throw new IllegalArgumentException("Negative graph evolution cursor");
    }

    public static GraphEvolutionCursor beginning(UUID runId) {
        return new GraphEvolutionCursor(runId, 0);
    }
}
