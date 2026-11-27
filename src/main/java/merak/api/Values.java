package merak.api;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

/** An immutable, shallow snapshot of named values. Payload objects remain caller owned. */
public final class Values {
    private static final Values EMPTY = new Values(Map.of());
    private final Map<String, Object> values;
    private final Object defaultValue;

    private Values(Map<String, ?> values) {
        this(values, null);
    }
    private Values(Map<String, ?> values, Object defaultValue) {
        this.defaultValue = defaultValue;
        Map<String, Object> copy = new LinkedHashMap<>();
        values.forEach((key, value) -> copy.put(Objects.requireNonNull(key, "key"),
                Objects.requireNonNull(value, "value")));
        this.values = Collections.unmodifiableMap(copy);
    }

    public static Values empty() { return EMPTY; }
    public static Values of(String key, Object value) { return copyOf(Map.of(key, value)); }
    public static Values copyOf(Map<String, ?> values) { return new Values(Objects.requireNonNull(values, "values")); }
    public static Values from(merak.core.base.ValueMap source) {
        return new Values(source.snapshot(), source.defaultValue());
    }
    public merak.core.base.ValueMap toValueMap() {
        merak.core.base.ValueMap target = new merak.core.base.ValueMap();
        values.forEach(target::setObject); target.setObject(defaultValue); return target;
    }
    public Map<String, Object> asMap() { return values; }
    public int size() { return values.size(); }
    public Optional<Object> get(String key) { return Optional.ofNullable(values.get(key)); }

    public <T> Optional<T> get(String key, Class<T> type) {
        return get(key).map(Objects.requireNonNull(type, "type")::cast);
    }

    public <T> T require(String key, Class<T> type) {
        return get(key, type).orElseThrow(() -> new NoSuchElementException("Missing value: " + key));
    }

    public Values mergedWith(Values other) {
        Map<String, Object> merged = new LinkedHashMap<>(values);
        merged.putAll(Objects.requireNonNull(other, "other").values);
        return new Values(merged, other.defaultValue == null ? defaultValue : other.defaultValue);
    }

    @Override public boolean equals(Object other) { return other instanceof Values v && values.equals(v.values) && Objects.equals(defaultValue, v.defaultValue); }
    @Override public int hashCode() { return Objects.hash(values, defaultValue); }
    @Override public String toString() { return values.toString(); }
}
