package merak.api;

import java.util.Objects;
import java.util.UUID;

/** 只读生命周期快照；transitionCount统计运行状态改变，不是节点协议修订号。 */
public record RunSnapshot(UUID runId, RunState state, long transitionCount) {
    public RunSnapshot {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(state, "state");
        if (transitionCount < 0) throw new IllegalArgumentException("Negative transition count");
    }

    public static RunSnapshot accepted(UUID id) {
        return new RunSnapshot(id, RunState.ACCEPTED, 0);
    }
}
