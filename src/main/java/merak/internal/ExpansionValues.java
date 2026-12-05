package merak.internal;

import merak.api.Values;
import java.util.List;
import java.util.Map;

/** 展开控制面冻结JSON数据并计量UTF-8；不调用任意业务对象的序列化方法。 */
public final class ExpansionValues {
    private static final com.fasterxml.jackson.databind.ObjectWriter JSON =
            new com.fasterxml.jackson.databind.ObjectMapper().writer();

    private ExpansionValues() {}

    public static Values freeze(Values values) {
        java.util.Objects.requireNonNull(values, "values");
        var frozen = JsonConfiguration.freeze(Values.copyOf(document(values)));
        var result = new merak.core.base.ValueMap();
        @SuppressWarnings("unchecked")
        Map<String, Object> named = (Map<String, Object>) frozen.get("named").orElseThrow();
        named.forEach(result::setObject);
        List<?> defaults = frozen.require("default", List.class);
        if (!defaults.isEmpty()) result.setObject(defaults.get(0));
        return Values.from(result);
    }

    public static Map<String, Object> document(Values values) {
        return Map.of(
                "named",
                values.asMap(),
                "default",
                values.defaultValue() == null ? List.of() : List.of(values.defaultValue()));
    }

    public static Values fromDocument(Object raw) {
        if (!(raw instanceof Map<?, ?> document)
                || !document.keySet().equals(java.util.Set.of("named", "default"))
                || !(document.get("named") instanceof Map<?, ?> named)
                || !(document.get("default") instanceof List<?> defaults)
                || defaults.size() > 1)
            throw new IllegalArgumentException("Invalid control values document");
        var value = new merak.core.base.ValueMap();
        named.forEach(
                (key, item) -> {
                    if (!(key instanceof String name))
                        throw new IllegalArgumentException("Invalid value name");
                    value.setObject(name, item);
                });
        if (!defaults.isEmpty()) value.setObject(defaults.get(0));
        return freeze(Values.from(value));
    }

    /** 仅计量调用方已验证/冻结的JSON；不用于序列化任意业务对象。 */
    public static int bytes(Object frozen, int maximum) {
        var count =
                new java.io.OutputStream() {
                    int size;

                    @Override
                    public void write(int value) throws java.io.IOException {
                        add(1);
                    }

                    @Override
                    public void write(byte[] bytes, int offset, int length)
                            throws java.io.IOException {
                        add(length);
                    }

                    private void add(int length) throws java.io.IOException {
                        if (length > maximum - size)
                            throw new java.io.IOException("Control JSON byte limit exceeded");
                        size += length;
                    }
                };
        try (count) {
            JSON.writeValue(count, frozen);
            return count.size;
        } catch (java.io.IOException failure) {
            throw new IllegalArgumentException("Control JSON byte limit exceeded", failure);
        }
    }
}
