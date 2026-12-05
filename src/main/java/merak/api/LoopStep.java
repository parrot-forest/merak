package merak.api;

import merak.internal.ExpansionValues;
import java.util.Map;
import java.util.Set;

/** 一轮成功子图必须在result中显式返回此数据，决定下一轮carry或有限结束。 */
public record LoopStep(Action action, Values state, Values output) {
    public enum Action {
        CONTINUE,
        FINISH
    }

    public static final String RESULT_KEY = "loopStep";

    public LoopStep {
        java.util.Objects.requireNonNull(action, "action");
        state = ExpansionValues.freeze(state);
        output = ExpansionValues.freeze(output);
    }

    public static LoopStep next(Values state) {
        return new LoopStep(Action.CONTINUE, state, Values.empty());
    }

    public static LoopStep finish(Values state, Values output) {
        return new LoopStep(Action.FINISH, state, output);
    }

    public Values toValues() {
        return ExpansionValues.freeze(
                Values.of(
                        RESULT_KEY,
                        Map.of(
                                "formatVersion",
                                1,
                                "action",
                                action.name(),
                                "state",
                                ExpansionValues.document(state),
                                "output",
                                ExpansionValues.document(output))));
    }

    public static LoopStep from(Values result) {
        Map<?, ?> document = ExpansionValues.freeze(result).require(RESULT_KEY, Map.class);
        if (!document.keySet().equals(Set.of("formatVersion", "action", "state", "output"))
                || !Integer.valueOf(1).equals(document.get("formatVersion"))
                || !(document.get("action") instanceof String action))
            throw new IllegalArgumentException("Invalid loop step document");
        return new LoopStep(
                Action.valueOf(action),
                ExpansionValues.fromDocument(document.get("state")),
                ExpansionValues.fromDocument(document.get("output")));
    }
}
