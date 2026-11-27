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

    public ValueMap() {
        valueMap = new HashMap<>();
    }

    public ValueMap(int size) {
        valueMap = new HashMap<>(size);
    }

    public void replace(ValueMap other) {
        this.value = other.value;
        this.valueMap = new HashMap<>(other.valueMap);
    }

    public void from(ValueMap other) {
        this.value = other.value;
        this.valueMap.putAll(other.valueMap);
    }

    public int getSize() {
        return valueMap.size();
    }
    public Map<String, Object> snapshot() { return new HashMap<>(valueMap); }
    public Object defaultValue() { return value; }

    public void setObject(Object value) {
        this.value = value;
    }

    public void setObject(String key, Object value) {
        valueMap.put(key, value);
    }

    public Try<Object> getObjectOrElseThrow(String key) {
        return Try.of(() -> valueMap.get(key));
    }

    public Option<Object> getObject() {
        return Option.of(this.value);
    }

    public Option<Object> getObject(String key) {
        return Option.of(getObjectOrElseThrow(key)
                .onFailure(e -> log.warn("getObject failed e:", e))
                .getOrNull());
    }

    public void setInteger(int value) {
        this.value = value;
    }

    public void setInteger(String key, int value) {
        valueMap.put(key, value);
    }

    public Try<Integer> getIntegerOrElseThrow(String key) {
        return Try.of(() -> (int) valueMap.get(key));
    }

    public Option<Integer> getInteger() {
        return Option.of(this.value).map(v -> (int)v);
    }

    public Option<Integer> getInteger(String key) {
        return Option.of(getIntegerOrElseThrow(key)
                        .onFailure(e -> log.warn("getInteger failed e:", e))
                .getOrNull());
    }

    public void setBoolean(boolean value) {
        this.value = value;
    }

    public void setBoolean(String key, boolean value) {
        valueMap.put(key, value);
    }

    public Try<Boolean> getBooleanOrElseThrow(String key) {
        return Try.of(() -> (boolean) valueMap.get(key));
    }

    public Option<Boolean> getBoolean() {
        return Option.of(this.value).map(v -> (boolean) v);
    }

    public Option<Boolean> getBoolean(String key) {
        return Option.of(getBooleanOrElseThrow(key)
                .onFailure(e -> log.warn("getBoolean failed e:", e))
                .getOrNull());
    }

    public void setString(String value) {
        this.value = value;
    }

    public void setString(String key, String value) {
        valueMap.put(key, value);
    }

    public Try<String> getStringOrElseThrow(String key) {
        return Try.of(() -> (String) valueMap.get(key));
    }

    public Option<String> getString() {
        return Option.of((String)this.value);
    }

    public Option<String> getString(String key) {
        return Option.of(getStringOrElseThrow(key)
                .onFailure(e -> log.warn("getString failed e:", e))
                .getOrNull());
    }

    public void setLong(long value) {
        this.value = value;
    }

    public void setLong(String key, long value) {
        valueMap.put(key, value);
    }

    public Try<Long> getLongOrElseThrow(String key) {
        return Try.of(() -> (long) valueMap.get(key));
    }

    public Option<Long> getLong() {
        return Option.of(this.value).map(v -> (long) v);
    }

    public Option<Long> getLong(String key) {
        return Option.of(getLongOrElseThrow(key)
                .onFailure(e -> log.warn("getLong failed e:", e))
                .getOrNull());
    }

    public void setDouble(double value) {
        this.value = value;
    }

    public void setDouble(String key, double value) {
        valueMap.put(key, value);
    }

    public Try<Double> getDoubleOrElseThrow(String key) {
        return Try.of(() -> (double) valueMap.get(key));
    }

    public Option<Double> getDouble() {
        return Option.of(this.value).map(v -> (double) v);
    }

    public Option<Double> getDouble(String key) {
        return Option.of(getDoubleOrElseThrow(key)
                .onFailure(e -> log.warn("getDouble failed e:", e))
                .getOrNull());
    }

    @Override
    public String toString() {
        return "ValueMap{" +
                "value=" + value +
                ", valueMap=" + valueMap +
                '}';
    }
}
