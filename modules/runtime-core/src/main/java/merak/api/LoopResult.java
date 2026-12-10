package merak.api;

import merak.internal.ExpansionValues;
import java.util.*;

/** 最终carry/输出和有界的最近轮次历史；丢弃数量明确保留。 */
public record LoopResult(
        String definition,
        int iterations,
        Values state,
        Values output,
        List<Iteration> history,
        int droppedHistory) {
    public static final String OUTPUT_KEY = "loop";

    public record Iteration(int number, LoopStep.Action action, Values state) {
        public Iteration {
            if (number < 1) throw new IllegalArgumentException("Invalid iteration");
            Objects.requireNonNull(action, "action");
            state = ExpansionValues.freeze(state);
        }

        public Map<String, Object> document() {
            return Map.of(
                    "number",
                    number,
                    "action",
                    action.name(),
                    "state",
                    ExpansionValues.document(state));
        }
    }

    public LoopResult {
        if (definition == null
                || !definition.matches("[A-Za-z0-9_.-]+")
                || iterations < 0
                || droppedHistory < 0)
            throw new IllegalArgumentException("Invalid loop result metadata");
        state = ExpansionValues.freeze(state);
        output = ExpansionValues.freeze(output);
        history = List.copyOf(history);
        if ((long) droppedHistory + history.size() != iterations)
            throw new IllegalArgumentException("Invalid history counts");
        for (int i = 0; i < history.size(); i++)
            if (history.get(i).number() != (long) droppedHistory + i + 1)
                throw new IllegalArgumentException("Invalid history order");
    }

    public Values toValues() {
        return ExpansionValues.freeze(
                Values.of(
                        OUTPUT_KEY,
                        Map.of(
                                "formatVersion",
                                1,
                                "definition",
                                definition,
                                "iterations",
                                iterations,
                                "state",
                                ExpansionValues.document(state),
                                "output",
                                ExpansionValues.document(output),
                                "droppedHistory",
                                droppedHistory,
                                "history",
                                history.stream().map(Iteration::document).toList())));
    }

    public static LoopResult from(Values output) {
        Map<?, ?> document = ExpansionValues.freeze(output).require(OUTPUT_KEY, Map.class);
        if (!document.keySet()
                        .equals(
                                Set.of(
                                        "formatVersion",
                                        "definition",
                                        "iterations",
                                        "state",
                                        "output",
                                        "droppedHistory",
                                        "history"))
                || !Integer.valueOf(1).equals(document.get("formatVersion"))
                || !(document.get("definition") instanceof String name)
                || !(document.get("iterations") instanceof Integer iterations)
                || !(document.get("droppedHistory") instanceof Integer dropped)
                || !(document.get("history") instanceof List<?> rows))
            throw new IllegalArgumentException("Invalid loop result document");
        var history = new ArrayList<Iteration>();
        for (Object raw : rows) {
            if (!(raw instanceof Map<?, ?> row)
                    || !row.keySet().equals(Set.of("number", "action", "state"))
                    || !(row.get("number") instanceof Integer number)
                    || !(row.get("action") instanceof String action))
                throw new IllegalArgumentException("Invalid loop history");
            history.add(
                    new Iteration(
                            number,
                            LoopStep.Action.valueOf(action),
                            ExpansionValues.fromDocument(row.get("state"))));
        }
        return new LoopResult(
                name,
                iterations,
                ExpansionValues.fromDocument(document.get("state")),
                ExpansionValues.fromDocument(document.get("output")),
                history,
                dropped);
    }
}
