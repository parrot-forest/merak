package merak.api;

import java.util.Objects;
import java.util.Optional;

/** 已解析的输入边快照；ANY_SUCCESS的其它输入可能尚未结束。只保留失败类型，不持有Throwable。 */
public record InputOutcome(
        NodeState state, Values output, Values result, Optional<String> failureType) {
    public InputOutcome {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(output, "output");
        Objects.requireNonNull(result, "result");
        Objects.requireNonNull(failureType, "failureType");
        if (state != NodeState.SUCCEEDED
                && (output.size() != 0
                        || output.defaultValue() != null
                        || result.size() != 0
                        || result.defaultValue() != null))
            throw new IllegalArgumentException("Only successful input edges can carry values");
    }

    public static InputOutcome state(NodeState state) {
        return new InputOutcome(state, Values.empty(), Values.empty(), Optional.empty());
    }
}
