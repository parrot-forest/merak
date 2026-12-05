package merak.store;

import merak.api.*;
import merak.graph.*;
import java.time.Instant;
import java.util.*;

/** 原owner产生的纯数据快照；常规提交不解释业务状态，终态单键对账校验其局部修改边界。 */
public record StoredRun(
        UUID runId,
        long revision,
        long ownerEpoch,
        GraphReference graph,
        TaskReference codec,
        Instant createdAt,
        Optional<Instant> deadline,
        RunState state,
        boolean suspended,
        Values checkpoint) {
    public StoredRun {
        Objects.requireNonNull(runId);
        Objects.requireNonNull(graph);
        Objects.requireNonNull(codec);
        Objects.requireNonNull(createdAt);
        Objects.requireNonNull(deadline);
        Objects.requireNonNull(state);
        if (revision < 0 || ownerEpoch < 1 || suspended && state.terminal())
            throw new IllegalArgumentException("Invalid stored run identity or state");
        deadline.ifPresent(
                value -> {
                    if (value.isBefore(createdAt))
                        throw new IllegalArgumentException("Deadline precedes run creation");
                });
        checkpoint = merak.internal.JsonConfiguration.freeze(checkpoint);
    }

    @Override
    public String toString() {
        return "StoredRun{runId="
                + runId
                + ", revision="
                + revision
                + ", ownerEpoch="
                + ownerEpoch
                + ", state="
                + state
                + ", suspended="
                + suspended
                + "}";
    }
}
