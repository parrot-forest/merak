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

    private sealed interface Frozen permits FrozenMap, FrozenList {
        int itemCount();

        int byteCount();

        int height();
    }

    /** 只由本类在完整验证后创建，调用方无法提供未经校验的复用标记。 */
    private static final class FrozenMap extends java.util.AbstractMap<String, Object>
            implements Frozen {
        private final Map<String, Object> entries;
        private final int itemCount;
        private final int byteCount;
        private final int height;

        private FrozenMap(Map<String, Object> entries, int itemCount, int byteCount, int height) {
            this.entries = Collections.unmodifiableMap(entries);
            this.itemCount = itemCount;
            this.byteCount = byteCount;
            this.height = height;
        }

        @Override
        public int itemCount() {
            return itemCount;
        }

        @Override
        public int byteCount() {
            return byteCount;
        }

        @Override
        public int height() {
            return height;
        }

        @Override
        public java.util.Set<Entry<String, Object>> entrySet() {
            return entries.entrySet();
        }

        @Override
        public java.util.Set<String> keySet() {
            return entries.keySet();
        }

        @Override
        public java.util.Collection<Object> values() {
            return entries.values();
        }

        @Override
        public Object get(Object key) {
            return entries.get(key);
        }

        @Override
        public int size() {
            return entries.size();
        }

        @Override
        public boolean containsKey(Object key) {
            return entries.containsKey(key);
        }

        @Override
        public Object put(String key, Object value) {
            return entries.put(key, value);
        }

        @Override
        public Object remove(Object key) {
            return entries.remove(key);
        }

        @Override
        public void putAll(Map<? extends String, ?> values) {
            entries.putAll(values);
        }

        @Override
        public void clear() {
            entries.clear();
        }

        @Override
        public Object putIfAbsent(String key, Object value) {
            return entries.putIfAbsent(key, value);
        }

        @Override
        public boolean remove(Object key, Object value) {
            return entries.remove(key, value);
        }

        @Override
        public boolean replace(String key, Object oldValue, Object newValue) {
            return entries.replace(key, oldValue, newValue);
        }

        @Override
        public Object replace(String key, Object value) {
            return entries.replace(key, value);
        }

        @Override
        public void replaceAll(
                java.util.function.BiFunction<? super String, ? super Object, ?> action) {
            entries.replaceAll(action);
        }

        @Override
        public Object computeIfAbsent(
                String key, java.util.function.Function<? super String, ?> action) {
            return entries.computeIfAbsent(key, action);
        }

        @Override
        public Object computeIfPresent(
                String key,
                java.util.function.BiFunction<? super String, ? super Object, ?> action) {
            return entries.computeIfPresent(key, action);
        }

        @Override
        public Object compute(
                String key,
                java.util.function.BiFunction<? super String, ? super Object, ?> action) {
            return entries.compute(key, action);
        }

        @Override
        public Object merge(
                String key,
                Object value,
                java.util.function.BiFunction<? super Object, ? super Object, ?> action) {
            return entries.merge(key, value, action);
        }
    }

    private static final class FrozenList extends java.util.AbstractList<Object>
            implements Frozen, java.util.RandomAccess {
        private final List<Object> entries;
        private final int itemCount;
        private final int byteCount;
        private final int height;

        private FrozenList(List<Object> entries, int itemCount, int byteCount, int height) {
            this.entries = List.copyOf(entries);
            this.itemCount = itemCount;
            this.byteCount = byteCount;
            this.height = height;
        }

        @Override
        public int itemCount() {
            return itemCount;
        }

        @Override
        public int byteCount() {
            return byteCount;
        }

        @Override
        public int height() {
            return height;
        }

        @Override
        public Object get(int index) {
            return entries.get(index);
        }

        @Override
        public int size() {
            return entries.size();
        }

        @Override
        public java.util.Iterator<Object> iterator() {
            return entries.iterator();
        }

        @Override
        public java.util.ListIterator<Object> listIterator(int index) {
            return entries.listIterator(index);
        }

        @Override
        public List<Object> subList(int start, int end) {
            return entries.subList(start, end);
        }

        @Override
        public Object set(int index, Object value) {
            return entries.set(index, value);
        }

        @Override
        public void add(int index, Object value) {
            entries.add(index, value);
        }

        @Override
        public boolean add(Object value) {
            return entries.add(value);
        }

        @Override
        public boolean addAll(java.util.Collection<?> values) {
            return entries.addAll(values);
        }

        @Override
        public boolean addAll(int index, java.util.Collection<?> values) {
            return entries.addAll(index, values);
        }

        @Override
        public Object remove(int index) {
            return entries.remove(index);
        }

        @Override
        public boolean remove(Object value) {
            return entries.remove(value);
        }

        @Override
        public boolean removeAll(java.util.Collection<?> values) {
            return entries.removeAll(values);
        }

        @Override
        public boolean retainAll(java.util.Collection<?> values) {
            return entries.retainAll(values);
        }

        @Override
        public void clear() {
            entries.clear();
        }

        @Override
        public void replaceAll(java.util.function.UnaryOperator<Object> action) {
            entries.replaceAll(action);
        }

        @Override
        public void sort(java.util.Comparator<? super Object> comparator) {
            entries.sort(comparator);
        }

        @Override
        public boolean removeIf(java.util.function.Predicate<? super Object> predicate) {
            return entries.removeIf(predicate);
        }
    }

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

        void subtree(Frozen subtree, int depth) {
            if (depth + subtree.height() > 64
                    || (long) count + subtree.itemCount() > 100_000
                    || (long) bytes + subtree.byteCount() > 1_048_576) throw invalid();
            count += subtree.itemCount();
            bytes += subtree.byteCount();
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
        if (value instanceof Frozen frozen) {
            budget.subtree(frozen, depth);
            return value;
        }
        int initialCount = budget.count;
        int initialBytes = budget.bytes;
        budget.item(depth);
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> frozen = new LinkedHashMap<>();
            int height = 0;
            for (var entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String key)) throw invalid();
                budget.text(key);
                Object child = freeze(entry.getValue(), depth + 1, budget);
                frozen.put(key, child);
                height = Math.max(height, 1 + height(child));
            }
            return new FrozenMap(
                    frozen, budget.count - initialCount, budget.bytes - initialBytes, height);
        }
        if (value instanceof List<?> list) {
            List<Object> frozen = new ArrayList<>();
            int height = 0;
            for (Object item : list) {
                Object child = freeze(item, depth + 1, budget);
                frozen.add(child);
                height = Math.max(height, 1 + height(child));
            }
            return new FrozenList(
                    frozen, budget.count - initialCount, budget.bytes - initialBytes, height);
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

    private static int height(Object value) {
        return value instanceof Frozen frozen ? frozen.height() : 0;
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException(
                "Configuration must contain bounded, non-null JSON values");
    }
}
