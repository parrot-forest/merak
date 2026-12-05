package merak.api;

import java.util.Objects;
import java.util.Optional;

/** 循环调度快照；轮次为1起算，主节点仍保留其父轮次身份。 */
public record LoopSnapshot(
        AttemptIdentity parent,
        String definition,
        Phase phase,
        int startedIterations,
        int completedIterations,
        int retainedHistory,
        int droppedHistory,
        int consumedIterations,
        long admittedNodes,
        Optional<String> failure) {
    public enum Phase {
        RUNNING,
        COMPLETED,
        FAILED,
        CANCELLED
    }

    public LoopSnapshot {
        Objects.requireNonNull(parent, "parent");
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(failure, "failure");
        if (startedIterations < 0
                || completedIterations < 0
                || completedIterations > startedIterations
                || retainedHistory < 0
                || droppedHistory < 0
                || (long) retainedHistory + droppedHistory != completedIterations
                || consumedIterations < startedIterations
                || admittedNodes < consumedIterations)
            throw new IllegalArgumentException("Invalid loop counters");
    }
}
