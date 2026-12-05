package merak.api;

import java.util.Objects;
import java.util.Optional;

/** 有限批次的只读状态；completedChildren只统计接纳的业务终态，不代表远端取消确认。 */
public record FanOutSnapshot(
        AttemptIdentity parent,
        String definition,
        int expectedChildren,
        boolean sealed,
        Phase phase,
        int activeChildren,
        int completedChildren,
        int failedChildren,
        Optional<String> failure) {
    public enum Phase {
        RUNNING,
        COMPLETED,
        FAILED,
        CANCELLED
    }

    public FanOutSnapshot {
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(failure, "failure");
        if (expectedChildren < 0
                || activeChildren < 0
                || completedChildren < 0
                || failedChildren < 0
                || (long) activeChildren + completedChildren > expectedChildren
                || failedChildren > completedChildren)
            throw new IllegalArgumentException("Invalid fan-out counts");
    }
}
