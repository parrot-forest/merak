package merak.agent;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentPlanFeedbackStateTest {
    @Test
    void feedbackAndRepairCountSurviveJdbcAndDuplicateDeliveryDoesNotConsumeAnotherRepair() {
        var state = AgentSessionStateTest.session();
        var model = state.reserveModel("model", "b".repeat(64));
        state.start(model.key());
        state.complete(model.key(), new ModelResponse.Usage(2, 3, 0), Values.empty());
        var usage = state.usage();
        state.recordPlanFeedback("after.plan.1", "c".repeat(64), true, 1);
        var restored =
                AgentSessionStateTest.restore(AgentSessionStateTest.jdbc(state.checkpoint()));
        restored.recordPlanFeedback("after.plan.1", "c".repeat(64), true, 1);
        assertEquals(1, restored.planRepairs());
        assertEquals(usage, restored.usage());
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.recordPlanFeedback("after.plan.1", "d".repeat(64), true, 1));
        assertThrows(
                IllegalArgumentException.class,
                () -> restored.recordPlanFeedback("after.plan.1", "c".repeat(64), false, 1));
        assertThrows(
                AgentBudgetExceededException.class,
                () -> restored.recordPlanFeedback("after.plan.2", "d".repeat(64), true, 1));
        restored.recordPlanFeedback("after.plan.2", "d".repeat(64), false, 1);
        assertEquals(1, restored.planRepairs());
        assertEquals(Set.of("after.plan.1", "after.plan.2"), restored.planFeedbackKeys());
        assertEquals(
                restored.checkpoint(),
                AgentSessionStateTest.restore(restored.checkpoint()).checkpoint());
    }

    @Test
    void sealedSessionsRejectNewFeedbackButAllowIdempotentOldFeedback() {
        var state = AgentSessionStateTest.session();
        state.recordPlanFeedback("after.plan", "c".repeat(64), true, 1);
        state.close();
        var restored = AgentSessionStateTest.restore(state.checkpoint());
        restored.recordPlanFeedback("after.plan", "c".repeat(64), true, 1);
        assertThrows(
                IllegalStateException.class,
                () -> restored.recordPlanFeedback("new", "c".repeat(64), false, 1));
    }

    @Test
    void invalidFeedbackEnvelopeIsRejectedWithoutChangingTheExistingSession() {
        var state = AgentSessionStateTest.session();
        state.recordPlanFeedback("after.plan", "c".repeat(64), true, 1);
        for (var bad :
                List.of(
                        Map.of(),
                        Map.of("after.plan", Map.of("hash", "invalid", "repair", true)),
                        Map.of("after.plan", Map.of("hash", "c".repeat(64), "repair", "true")),
                        Map.of(
                                "after.plan",
                                Map.of("hash", "c".repeat(64), "repair", true, "extra", 1)))) {
            var data = new LinkedHashMap<>(state.checkpoint().asMap());
            data.put("planFeedback", bad);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> AgentSessionStateTest.restore(Values.copyOf(data)));
        }
        var original = state.checkpoint();
        for (var entry :
                Map.<String, Object>of("planFeedbackCount", 0, "planRepairs", 0).entrySet()) {
            var changed = new LinkedHashMap<>(original.asMap());
            changed.put(entry.getKey(), entry.getValue());
            assertThrows(
                    IllegalArgumentException.class,
                    () -> AgentSessionStateTest.restore(Values.copyOf(changed)));
        }
        var changed = new LinkedHashMap<>(original.asMap());
        changed.put(
                "planFeedback",
                Map.of("after.plan", Map.of("hash", "c".repeat(64), "repair", false)));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentSessionStateTest.restore(Values.copyOf(changed)));
        assertEquals(1, state.planRepairs());
    }
}
