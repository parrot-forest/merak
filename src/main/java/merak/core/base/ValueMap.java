package merak.core.base;

import io.vavr.control.Option;
import io.vavr.control.Try;
import java.util.HashMap;
import java.util.Map;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class ValueMap {
    private Object value = null;
    private Map<String, Object> valueMap;
    private boolean frozen;

    protected final void freezeValues() {
        frozen = true;
    }

    private void requireMutable() {
        if (frozen)
            throw new UnsupportedOperationException(
                    "Values are immutable; create a mutable copy before modifying them");
    }

    public ValueMap() {
        valueMap = new HashMap<>();
    }

    public ValueMap(int size) {
        valueMap = new HashMap<>(size);
    }

    public void replace(ValueMap other) {
        requireMutable();
        this.value = other.value;
        this.valueMap = new HashMap<>(other.valueMap);
    }

    public void from(ValueMap other) {
        requireMutable();
        this.value = other.value;
        this.valueMap.putAll(other.valueMap);
    }

    public int getSize() {
        return valueMap.size();
    }

    public boolean containsKey(String key) {
        return valueMap.containsKey(key);
    }

    public Map<String, Object> snapshot() {
        return new HashMap<>(valueMap);
    }

    public Object defaultValue() {
        return value;
    }

    public void setObject(Object value) {
        requireMutable();
        this.value = value;
    }

    public void setObject(String key, Object value) {
        requireMutable();
        valueMap.put(key, value);
    }

    public Try<Object> getObjectOrElseThrow(String key) {
        return Try.of(() -> valueMap.get(key));
    }

    public Option<Object> getObject() {
        return Option.of(this.value);
    }

    public Option<Object> getObject(String key) {
        return Option.of(getObjectOrElseThrow(key).getOrNull());
    }

    public void setInteger(int value) {
        setObject(value);
    }

    public void setInteger(String key, int value) {
        setObject(key, value);
    }

    public Try<Integer> getIntegerOrElseThrow(String key) {
        return Try.of(() -> (int) valueMap.get(key));
    }

    public Option<Integer> getInteger() {
        return Option.of(this.value).map(v -> (int) v);
    }

    public Option<Integer> getInteger(String key) {
        return Option.of(getIntegerOrElseThrow(key).getOrNull());
    }

    public void setBoolean(boolean value) {
        setObject(value);
    }

    public void setBoolean(String key, boolean value) {
        setObject(key, value);
    }

    public Try<Boolean> getBooleanOrElseThrow(String key) {
        return Try.of(() -> (boolean) valueMap.get(key));
    }

    public Option<Boolean> getBoolean() {
        return Option.of(this.value).map(v -> (boolean) v);
    }

    public Option<Boolean> getBoolean(String key) {
        return Option.of(getBooleanOrElseThrow(key).getOrNull());
    }

    public void setString(String value) {
        setObject(value);
    }

    public void setString(String key, String value) {
        setObject(key, value);
    }

    public Try<String> getStringOrElseThrow(String key) {
        return Try.of(() -> (String) valueMap.get(key));
    }

    public Option<String> getString() {
        return Option.of((String) this.value);
    }

    public Option<String> getString(String key) {
        return Option.of(getStringOrElseThrow(key).getOrNull());
    }

    public void setLong(long value) {
        setObject(value);
    }

    public void setLong(String key, long value) {
        setObject(key, value);
    }

    public Try<Long> getLongOrElseThrow(String key) {
        return Try.of(() -> (long) valueMap.get(key));
    }

    public Option<Long> getLong() {
        return Option.of(this.value).map(v -> (long) v);
    }

    public Option<Long> getLong(String key) {
        return Option.of(getLongOrElseThrow(key).getOrNull());
    }

    public void setDouble(double value) {
        setObject(value);
    }

    public void setDouble(String key, double value) {
        setObject(key, value);
    }

    public Try<Double> getDoubleOrElseThrow(String key) {
        return Try.of(() -> (double) valueMap.get(key));
    }

    public Option<Double> getDouble() {
        return Option.of(this.value).map(v -> (double) v);
    }

    public Option<Double> getDouble(String key) {
        return Option.of(getDoubleOrElseThrow(key).getOrNull());
    }

    @Override
    public String toString() {
        return "ValueMap{size="
                + valueMap.size()
                + ", hasDefault="
                + (value != null)
                + ", frozen="
                + frozen
                + '}';
    }
}
