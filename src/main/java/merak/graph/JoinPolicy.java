package merak.graph;

import merak.api.NodeState;
import java.util.Collection;
import java.util.Objects;

/** ANY_SUCCESS使用首个已接纳成功，未获胜分支继续执行，运行仍等待它们结束。 */
public enum JoinPolicy {
    ALL_SUCCESS,
    ALL_TERMINAL,
    ANY_SUCCESS;

    public enum Decision {
        WAIT,
        EXECUTE,
        SKIP,
        FAIL,
        CANCEL
    }

    public Decision decide(Collection<NodeState> states) {
        Objects.requireNonNull(states, "states");
        boolean pending = false,
                success = false,
                failure = false,
                cancelled = false,
                skipped = false;
        for (var state : states) {
            Objects.requireNonNull(state, "state");
            pending |= !state.terminal();
            success |= state == NodeState.SUCCEEDED;
            failure |= state == NodeState.FAILED || state == NodeState.TIMED_OUT;
            cancelled |= state == NodeState.CANCELLED;
            skipped |= state == NodeState.SKIPPED;
        }
        if (states.isEmpty()) return Decision.EXECUTE;
        if (this == ANY_SUCCESS && success) return Decision.EXECUTE;
        if (pending) return Decision.WAIT;
        if (this == ALL_TERMINAL) return Decision.EXECUTE;
        if (failure) return Decision.FAIL;
        if (cancelled) return Decision.CANCEL;
        if (skipped || this == ANY_SUCCESS) return Decision.SKIP;
        return Decision.EXECUTE;
    }
}
