package merak.internal;

import merak.api.Values;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 版本化任务配置仅接收JSON值；冻结时不反射或序列化任意业务对象。 */
public final class JsonConfiguration {
    private static final java.util.Set<Class<?>> NUMBER_TYPES =
            java.util.Set.of(
                    Byte.class,
                    Short.class,
                    Integer.class,
                    Long.class,
                    BigInteger.class,
                    BigDecimal.class,
                    Double.class,
                    Float.class);

    private JsonConfiguration() {}

    private static final class Budget {
        private int count, bytes;

        void item(int depth) {
            if (depth > 64 || ++count > 100_000 || ++bytes > 1_048_576) throw invalid();
        }

        void text(String text) {
            if (text.length() > 65_536) throw invalid();
            bytes = Math.addExact(bytes, text.getBytes(StandardCharsets.UTF_8).length);
            if (bytes > 1_048_576) throw invalid();
        }
    }

    public static Values freeze(Values values) {
        java.util.Objects.requireNonNull(values, "configuration");
        if (values.defaultValue() != null)
            throw new IllegalArgumentException("JSON configuration has no default slot");
        @SuppressWarnings("unchecked")
        Map<String, Object> frozen = (Map<String, Object>) freeze(values.asMap(), 0, new Budget());
        return Values.copyOf(frozen);
    }

    /** 对已冻结配置作带类型、保留顺序的结构摘要，不序列化任意业务对象。 */
    public static String fingerprint(Values frozen) {
        if (frozen.defaultValue() != null) throw invalid();
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            try (var stream =
                            new java.security.DigestOutputStream(
                                    java.io.OutputStream.nullOutputStream(), digest);
                    var json =
                            new com.fasterxml.jackson.core.JsonFactory().createGenerator(stream)) {
                fingerprint(frozen.asMap(), json, 0);
            }
            return java.util.HexFormat.of().formatHex(digest.digest());
        } catch (java.io.IOException | java.security.NoSuchAlgorithmException failure) {
            throw new IllegalStateException(failure);
        }
    }

    private static void fingerprint(
            Object value, com.fasterxml.jackson.core.JsonGenerator json, int depth)
            throws java.io.IOException {
        if (depth > 64) throw invalid();
        json.writeStartArray();
        if (value instanceof Map<?, ?> map) {
            json.writeString("object");
            json.writeStartArray();
            for (var entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String key)) throw invalid();
                json.writeStartArray();
                json.writeString(key);
                fingerprint(entry.getValue(), json, depth + 1);
                json.writeEndArray();
            }
            json.writeEndArray();
        } else if (value instanceof List<?> list) {
            json.writeString("array");
            json.writeStartArray();
            for (Object child : list) fingerprint(child, json, depth + 1);
            json.writeEndArray();
        } else if (value instanceof String text) {
            json.writeString("string");
            json.writeString(text);
        } else if (value instanceof Boolean flag) {
            json.writeString("boolean");
            json.writeBoolean(flag);
        } else if (value != null && NUMBER_TYPES.contains(value.getClass())) {
            json.writeString(value.getClass().getName());
            json.writeString(value.toString());
        } else throw invalid();
        json.writeEndArray();
    }

    private static Object freeze(Object value, int depth, Budget budget) {
        budget.item(depth);
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> frozen = new LinkedHashMap<>();
            for (var entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String key)) throw invalid();
                budget.text(key);
                frozen.put(key, freeze(entry.getValue(), depth + 1, budget));
            }
            return Collections.unmodifiableMap(frozen);
        }
        if (value instanceof List<?> list) {
            List<Object> frozen = new ArrayList<>();
            for (Object item : list) frozen.add(freeze(item, depth + 1, budget));
            return List.copyOf(frozen);
        }
        if (value instanceof String text) {
            budget.text(text);
            return text;
        }
        if (value instanceof Boolean) return value;
        if (value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long) {
            budget.text(value.toString());
            return value;
        }
        if (value != null && value.getClass() == BigInteger.class) {
            BigInteger integer = (BigInteger) value;
            if (integer.bitLength() > 425) throw invalid();
            budget.text(integer.toString());
            return value;
        }
        if (value != null && value.getClass() == BigDecimal.class) {
            BigDecimal decimal = (BigDecimal) value;
            if (decimal.precision() > 128
                    || !Double.isFinite(decimal.doubleValue())
                    || (decimal.doubleValue() == 0 && decimal.signum() != 0)) throw invalid();
            budget.text(decimal.toString());
            return value;
        }
        if (value instanceof Double number && Double.isFinite(number)) {
            budget.text(number.toString());
            return value;
        }
        if (value instanceof Float number && Float.isFinite(number)) {
            budget.text(number.toString());
            return value;
        }
        throw invalid();
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(
                "Configuration must contain bounded, non-null JSON values");
    }
}
