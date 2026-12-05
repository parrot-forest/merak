package merak.api;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** owner提交的有界元数据事件，不包含参数、结果正文或异常消息。 */
public record RunEvent(
        UUID runId,
        long sequence,
        long revision,
        Kind kind,
        Optional<NodeIdentity> node,
        Optional<AttemptIdentity> attempt,
        String state,
        Optional<CompletionRejection> rejection,
        Optional<merak.graph.GraphReference> graphReference,
        Optional<TaskEvent> taskEvent) {
    public RunEvent(
            UUID runId,
            long sequence,
            long revision,
            Kind kind,
            Optional<NodeIdentity> node,
            Optional<AttemptIdentity> attempt,
            String state,
            Optional<CompletionRejection> rejection,
            Optional<merak.graph.GraphReference> graphReference) {
        this(
                runId,
                sequence,
                revision,
                kind,
                node,
                attempt,
                state,
                rejection,
                graphReference,
                Optional.empty());
    }

    public RunEvent(
            UUID runId,
            long sequence,
            long revision,
            Kind kind,
            Optional<NodeIdentity> node,
            Optional<AttemptIdentity> attempt,
            String state,
            Optional<CompletionRejection> rejection) {
        this(runId, sequence, revision, kind, node, attempt, state, rejection, Optional.empty());
    }

    public enum Kind {
        RUN_STATE,
        NODE_STATE,
        COMPLETION_REJECTED,
        TASK_EVENT
    }

    public RunEvent {
        Objects.requireNonNull(runId, "runId");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(node, "node");
        Objects.requireNonNull(attempt, "attempt");
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(rejection, "rejection");
        Objects.requireNonNull(graphReference, "graphReference");
        Objects.requireNonNull(taskEvent, "taskEvent");
        if ((kind == Kind.TASK_EVENT) != taskEvent.isPresent())
            throw new IllegalArgumentException("Invalid task event metadata");
        if (sequence < 1 || revision < 0 || state.length() > 32)
            throw new IllegalArgumentException("Invalid event metadata");
    }
}
