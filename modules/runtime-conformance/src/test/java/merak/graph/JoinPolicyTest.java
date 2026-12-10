package merak.graph;

import merak.api.NodeState;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class JoinPolicyTest {
    @Test
    void completeTwoInputTruthTableAndPendingStatesMatchTheDeclaredPolicies() {
        var states =
                List.of(
                        NodeState.PENDING,
                        NodeState.RUNNING,
                        NodeState.SUCCEEDED,
                        NodeState.FAILED,
                        NodeState.TIMED_OUT,
                        NodeState.SKIPPED,
                        NodeState.CANCELLED);
        for (var policy : JoinPolicy.values()) {
            assertEquals(JoinPolicy.Decision.EXECUTE, policy.decide(List.of()));
            for (var a : states)
                for (var b : states) {
                    JoinPolicy.Decision expected;
                    if (policy == JoinPolicy.ANY_SUCCESS
                            && (a == NodeState.SUCCEEDED || b == NodeState.SUCCEEDED))
                        expected = JoinPolicy.Decision.EXECUTE;
                    else if (!a.terminal() || !b.terminal()) expected = JoinPolicy.Decision.WAIT;
                    else if (policy == JoinPolicy.ALL_TERMINAL
                            || a == NodeState.SUCCEEDED && b == NodeState.SUCCEEDED)
                        expected = JoinPolicy.Decision.EXECUTE;
                    else if (a == NodeState.FAILED
                            || a == NodeState.TIMED_OUT
                            || b == NodeState.FAILED
                            || b == NodeState.TIMED_OUT) expected = JoinPolicy.Decision.FAIL;
                    else if (a == NodeState.CANCELLED || b == NodeState.CANCELLED)
                        expected = JoinPolicy.Decision.CANCEL;
                    else expected = JoinPolicy.Decision.SKIP;
                    assertEquals(
                            expected, policy.decide(List.of(a, b)), policy + " " + a + "/" + b);
                }
        }
        assertThrows(NullPointerException.class, () -> JoinPolicy.ALL_SUCCESS.decide(null));
        assertThrows(
                NullPointerException.class,
                () ->
                        JoinPolicy.ALL_SUCCESS.decide(
                                java.util.Arrays.asList(NodeState.SUCCEEDED, null)));
    }

    @Test
    void
            allThreeInputPermutationsIncludeEveryWaitingStateAndPreserveFailureCancellationAndSkipPriority() {
        int checked = 0;
        for (var a : NodeState.values())
            for (var b : NodeState.values())
                for (var c : NodeState.values()) {
                    var inputs = List.of(a, b, c);
                    for (var policy : JoinPolicy.values()) {
                        JoinPolicy.Decision expected;
                        if (policy == JoinPolicy.ANY_SUCCESS
                                && inputs.contains(NodeState.SUCCEEDED))
                            expected = JoinPolicy.Decision.EXECUTE;
                        else if (inputs.stream().anyMatch(state -> !state.terminal()))
                            expected = JoinPolicy.Decision.WAIT;
                        else if (policy == JoinPolicy.ALL_TERMINAL
                                || inputs.stream().allMatch(state -> state == NodeState.SUCCEEDED))
                            expected = JoinPolicy.Decision.EXECUTE;
                        else if (inputs.contains(NodeState.FAILED)
                                || inputs.contains(NodeState.TIMED_OUT))
                            expected = JoinPolicy.Decision.FAIL;
                        else if (inputs.contains(NodeState.CANCELLED))
                            expected = JoinPolicy.Decision.CANCEL;
                        else expected = JoinPolicy.Decision.SKIP;
                        assertEquals(expected, policy.decide(inputs), () -> policy + " " + inputs);
                        checked++;
                    }
                }
        assertEquals(
                NodeState.values().length
                        * NodeState.values().length
                        * NodeState.values().length
                        * JoinPolicy.values().length,
                checked);
    }
}
