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
        this(values, (Object) null);
    }

    private Values(Map<String, ?> values, Object defaultValue) {
        this.defaultValue = defaultValue;
        Map<String, Object> copy = new LinkedHashMap<>();
        values.forEach(
                (key, value) ->
                        copy.put(
                                Objects.requireNonNull(key, "key"),
                                Objects.requireNonNull(value, "value")));
        this.values = Collections.unmodifiableMap(copy);
    }

    // 仅接收本类新建且验证过的Map，发布后不再保留可变引用。
    private Values(Object defaultValue, Map<String, Object> owned) {
        this.defaultValue = defaultValue;
        this.values = Collections.unmodifiableMap(owned);
    }

    private Values(String key, Object value) {
        this.defaultValue = null;
        this.values =
                Map.of(Objects.requireNonNull(key, "key"), Objects.requireNonNull(value, "value"));
    }

    public static Values empty() {
        return EMPTY;
    }

    public static Values of(String key, Object value) {
        return new Values(key, value);
    }

    public static Values copyOf(Map<String, ?> values) {
        Objects.requireNonNull(values, "values");
        return values.isEmpty() ? EMPTY : new Values(values);
    }

    public static Values from(merak.core.base.ValueMap source) {
        return new Values(source.snapshot(), source.defaultValue());
    }

    public merak.core.base.ValueMap toValueMap() {
        merak.core.base.ValueMap target = new merak.core.base.ValueMap(values.size());
        copyTo(target);
        return target;
    }

    /** 复制外层键值与默认槽到调用方的可变容器；业务对象保持浅引用。 */
    public void copyTo(merak.core.base.ValueMap target) {
        Objects.requireNonNull(target, "target");
        values.forEach(target::setObject);
        target.setObject(defaultValue);
    }

    public Object defaultValue() {
        return defaultValue;
    }

    public Map<String, Object> asMap() {
        return values;
    }

    public int size() {
        return values.size();
    }

    public Optional<Object> get(String key) {
        return Optional.ofNullable(values.get(key));
    }

    public <T> Optional<T> get(String key, Class<T> type) {
        return get(key).map(Objects.requireNonNull(type, "type")::cast);
    }

    public <T> T require(String key, Class<T> type) {
        return get(key, type)
                .orElseThrow(() -> new NoSuchElementException("Missing value: " + key));
    }

    public Values mergedWith(Values other) {
        Objects.requireNonNull(other, "other");
        if (other.values.isEmpty() && other.defaultValue == null) return this;
        if (values.isEmpty() && defaultValue == null) return other;
        Map<String, Object> merged = new LinkedHashMap<>(values);
        merged.putAll(other.values);
        return new Values(other.defaultValue == null ? defaultValue : other.defaultValue, merged);
    }

    /** 按传入顺序合并；后者覆盖命名键，最后一个非null默认槽胜出，只复制一遍容器。 */
    public static Values mergeAll(Iterable<Values> contributions) {
        Objects.requireNonNull(contributions, "contributions");
        Map<String, Object> merged = null;
        Object defaultValue = null;
        for (Values contribution : contributions) {
            Objects.requireNonNull(contribution, "contribution");
            if (!contribution.values.isEmpty()) {
                if (merged == null) {
                    merged = new LinkedHashMap<>();
                }
                merged.putAll(contribution.values);
            }
            if (contribution.defaultValue != null) defaultValue = contribution.defaultValue;
        }
        if (merged == null) {
            return defaultValue == null ? EMPTY : new Values(defaultValue, Map.of());
        }
        return new Values(defaultValue, merged);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof Values v
                && values.equals(v.values)
                && Objects.equals(defaultValue, v.defaultValue);
    }

    @Override
    public int hashCode() {
        return Objects.hash(values, defaultValue);
    }

    @Override
    public String toString() {
        return "Values{size=" + values.size() + ", hasDefault=" + (defaultValue != null) + '}';
    }
}
