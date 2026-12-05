package merak.internal;

import merak.api.InvalidCheckpointException;
import merak.api.NodeState;
import merak.api.Values;
import merak.graph.RetryPolicy;
import java.util.*;

/** 恢复诊断与原重试分类；不重建宿主异常、消息或异常链。 */
final class CheckpointFailure extends Exception {
    private static final long serialVersionUID = 1L;
    final String originalType;
    final NodeState nodeState;
    final boolean timeout;
    final Optional<RetryPolicy.FailureKind> retryKind;

    private CheckpointFailure(
            String type, NodeState state, boolean timeout, Optional<RetryPolicy.FailureKind> kind) {
        super("Recovered task failure: " + type, null, false, false);
        originalType = type;
        nodeState = state;
        this.timeout = timeout;
        retryKind = kind;
    }

    static List<Map<String, Object>> encode(Throwable failure, RetryPolicy.FailureKind kind) {
        if (failure == null) return List.of();
        var state =
                failure instanceof CheckpointFailure restored
                        ? restored.nodeState
                        : failure instanceof merak.api.AttemptTimeoutException
                                        || failure instanceof merak.api.EventWaitTimeoutException
                                ? NodeState.TIMED_OUT
                                : failure instanceof java.util.concurrent.CancellationException
                                                || failure instanceof InterruptedException
                                        ? NodeState.CANCELLED
                                        : NodeState.FAILED;
        return List.of(
                Map.of(
                        "type",
                        type(failure),
                        "state",
                        state.name(),
                        "timeout",
                        timeout(failure),
                        "retryKind",
                        Optional.ofNullable(kind).map(Enum::name).stream().toList()));
    }

    static Throwable decode(List<?> values) {
        if (values.isEmpty()) return null;
        if (values.size() != 1)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.DATA);
        var row = CheckpointValues.object(values.get(0));
        CheckpointValues.fields(row, "type", "state", "timeout", "retryKind");
        String type = CheckpointValues.text(row, "type");
        var state = NodeState.valueOf(CheckpointValues.text(row, "state"));
        var kind = CheckpointValues.list(row, "retryKind");
        if (!type.matches("[A-Za-z_$][A-Za-z0-9_$.]{0,511}")
                || state != NodeState.FAILED
                        && state != NodeState.TIMED_OUT
                        && state != NodeState.CANCELLED
                || kind.size() > 1)
            throw CheckpointValues.invalid(InvalidCheckpointException.Reason.STATE);
        return new CheckpointFailure(
                type,
                state,
                CheckpointValues.flag(row, "timeout"),
                kind.isEmpty()
                        ? Optional.empty()
                        : Optional.of(RetryPolicy.FailureKind.valueOf((String) kind.get(0))));
    }

    static String type(Throwable failure) {
        return failure instanceof CheckpointFailure restored
                ? restored.originalType
                : failure.getClass().getName();
    }

    static boolean timeout(Throwable failure) {
        return failure instanceof java.util.concurrent.TimeoutException
                || failure instanceof CheckpointFailure restored && restored.timeout;
    }
}
