package merak.api;

import java.util.*;

/** 保留输入顺序的子图结果；COLLECT_ALL的逐项失败不会伪装成业务成功。 */
public record FanOutResult(String definition, List<Item> items) {
    public static final String OUTPUT_KEY = "fanOut";

    public record Item(
            int index,
            String key,
            NodeState state,
            Values output,
            Values result,
            Optional<String> failureType) {
        public Item {
            if (index < 0
                    || key == null
                    || key.isBlank()
                    || !Objects.requireNonNull(state, "state").terminal())
                throw new IllegalArgumentException("Invalid child result metadata");
            Objects.requireNonNull(output, "output");
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(failureType, "failureType");
        }
    }

    public FanOutResult {
        if (definition == null || !definition.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid fan-out result definition");
        items = List.copyOf(items);
        for (int i = 0; i < items.size(); i++)
            if (items.get(i).index() != i)
                throw new IllegalArgumentException("Child results must keep input order");
    }

    public long failedChildren() {
        return items.stream().filter(item -> item.state() != NodeState.SUCCEEDED).count();
    }

    public Values toValues() {
        List<Object> rows = new ArrayList<>();
        for (var item : items)
            rows.add(
                    Map.of(
                            "index",
                            item.index(),
                            "key",
                            item.key(),
                            "state",
                            item.state().name(),
                            "output",
                            document(item.output()),
                            "result",
                            document(item.result()),
                            "failureType",
                            item.failureType().map(List::of).orElseGet(List::of)));
        return merak.internal.ExpansionValues.freeze(
                Values.of(
                        OUTPUT_KEY,
                        Map.of(
                                "formatVersion",
                                1,
                                "definition",
                                definition,
                                "failedChildren",
                                (int) failedChildren(),
                                "items",
                                rows)));
    }

    private static Map<String, Object> document(Values values) {
        return Map.of(
                "named",
                values.asMap(),
                "default",
                values.defaultValue() == null ? List.of() : List.of(values.defaultValue()));
    }

    public static FanOutResult from(Values output) {
        Values frozen = merak.internal.ExpansionValues.freeze(output);
        Map<?, ?> root = frozen.require(OUTPUT_KEY, Map.class);
        if (!Integer.valueOf(1).equals(root.get("formatVersion")))
            throw new IllegalArgumentException("Unsupported fan-out result version");
        if (!(root.get("definition") instanceof String definition)
                || !(root.get("items") instanceof List<?> rows))
            throw new IllegalArgumentException("Invalid fan-out result");
        var items = new ArrayList<Item>();
        for (Object raw : rows) {
            if (!(raw instanceof Map<?, ?> row)
                    || !(row.get("index") instanceof Integer index)
                    || !(row.get("key") instanceof String key)
                    || !(row.get("state") instanceof String state)
                    || !(row.get("failureType") instanceof List<?> failure)
                    || failure.size() > 1
                    || !failure.isEmpty() && !(failure.get(0) instanceof String))
                throw new IllegalArgumentException("Invalid child result");
            items.add(
                    new Item(
                            index,
                            key,
                            NodeState.valueOf(state),
                            values(row.get("output")),
                            values(row.get("result")),
                            failure.isEmpty()
                                    ? Optional.empty()
                                    : Optional.of((String) failure.get(0))));
        }
        var result = new FanOutResult(definition, items);
        if (!(root.get("failedChildren") instanceof Integer count)
                || count != result.failedChildren())
            throw new IllegalArgumentException("Invalid child failure count");
        return result;
    }

    private static Values values(Object raw) {
        if (!(raw instanceof Map<?, ?> map)
                || !(map.get("named") instanceof Map<?, ?> named)
                || !(map.get("default") instanceof List<?> defaults)
                || defaults.size() > 1) throw new IllegalArgumentException("Invalid child values");
        var value = new merak.core.base.ValueMap();
        named.forEach((key, item) -> value.setObject((String) key, item));
        if (!defaults.isEmpty()) value.setObject(defaults.get(0));
        return Values.from(value);
    }
}
