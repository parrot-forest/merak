package merak.store;

import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.*;
import merak.api.Values;
import java.io.*;
import java.math.*;
import java.util.*;

/** 封闭的JSON类型标签；不启用Java反序列化、默认多态或反射类名。 */
final class StoreEncoding {
    private static final ObjectMapper JSON =
            new ObjectMapper(
                    JsonFactory.builder()
                            .streamReadConstraints(
                                    StreamReadConstraints.builder()
                                            .maxNestingDepth(256)
                                            .maxStringLength(65_536)
                                            .maxNumberLength(256)
                                            .build())
                            .build());

    private StoreEncoding() {}

    static byte[] encode(Values data, int maximum) {
        data = merak.internal.JsonConfiguration.freeze(data);
        var buffer = new ByteArrayOutputStream(Math.min(maximum, 8192));
        var limited =
                new FilterOutputStream(buffer) {
                    private int size;

                    private void add(int length) throws IOException {
                        if (length > maximum - size) throw new IOException("Store byte limit");
                        size += length;
                    }

                    @Override
                    public void write(int value) throws IOException {
                        add(1);
                        out.write(value);
                    }

                    @Override
                    public void write(byte[] bytes, int offset, int length) throws IOException {
                        add(length);
                        out.write(bytes, offset, length);
                    }
                };
        try (var writer = JSON.getFactory().createGenerator(limited)) {
            write(data.asMap(), writer);
        } catch (IOException failure) {
            throw new RunStoreException(RunStoreException.Code.LIMIT_EXCEEDED);
        }
        return buffer.toByteArray();
    }

    static Values decode(byte[] bytes, int maximum) {
        if (bytes == null || bytes.length > maximum)
            throw new RunStoreException(RunStoreException.Code.CORRUPT_DATA);
        try (var parser = JSON.getFactory().createParser(bytes)) {
            JsonNode tree = JSON.readTree(parser);
            if (tree == null || parser.nextToken() != null) throw invalid();
            Object data = read(tree, 0);
            if (!(data instanceof Map<?, ?> map)) throw invalid();
            var result = new LinkedHashMap<String, Object>();
            map.forEach((key, value) -> result.put((String) key, value));
            return merak.internal.JsonConfiguration.freeze(Values.copyOf(result));
        } catch (IOException | IllegalArgumentException | ArithmeticException failure) {
            throw new RunStoreException(RunStoreException.Code.CORRUPT_DATA);
        }
    }

    private static void write(Object value, JsonGenerator json) throws IOException {
        json.writeStartArray();
        if (value instanceof Map<?, ?> map) {
            json.writeString("object");
            json.writeStartArray();
            for (var entry : map.entrySet()) {
                json.writeStartArray();
                json.writeString((String) entry.getKey());
                write(entry.getValue(), json);
                json.writeEndArray();
            }
            json.writeEndArray();
        } else if (value instanceof List<?> list) {
            json.writeString("array");
            json.writeStartArray();
            for (var item : list) write(item, json);
            json.writeEndArray();
        } else if (value instanceof String text) {
            json.writeString("string");
            json.writeString(text);
        } else if (value instanceof Boolean flag) {
            json.writeString("boolean");
            json.writeBoolean(flag);
        } else {
            String tag =
                    value instanceof Byte
                            ? "i8"
                            : value instanceof Short
                                    ? "i16"
                                    : value instanceof Integer
                                            ? "i32"
                                            : value instanceof Long
                                                    ? "i64"
                                                    : value instanceof BigInteger
                                                            ? "bigint"
                                                            : value instanceof BigDecimal
                                                                    ? "decimal"
                                                                    : value instanceof Float
                                                                            ? "f32"
                                                                            : value
                                                                                            instanceof
                                                                                            Double
                                                                                    ? "f64"
                                                                                    : null;
            if (tag == null) throw invalid();
            json.writeString(tag);
            json.writeString(value.toString());
        }
        json.writeEndArray();
    }

    private static Object read(JsonNode node, int depth) {
        if (depth > 64 || !node.isArray() || node.size() != 2 || !node.get(0).isTextual())
            throw invalid();
        String tag = node.get(0).textValue();
        var data = node.get(1);
        if (tag.equals("object")) {
            if (!data.isArray()) throw invalid();
            var map = new LinkedHashMap<String, Object>();
            for (var entry : data) {
                if (!entry.isArray()
                        || entry.size() != 2
                        || !entry.get(0).isTextual()
                        || map.containsKey(entry.get(0).textValue())) throw invalid();
                map.put(entry.get(0).textValue(), read(entry.get(1), depth + 1));
            }
            return map;
        }
        if (tag.equals("array")) {
            if (!data.isArray()) throw invalid();
            var list = new ArrayList<>();
            for (var item : data) list.add(read(item, depth + 1));
            return list;
        }
        if (tag.equals("boolean")) {
            if (!data.isBoolean()) throw invalid();
            return data.booleanValue();
        }
        if (!data.isTextual()) throw invalid();
        String text = data.textValue();
        if (!tag.equals("string") && text.length() > 256) throw invalid();
        return switch (tag) {
            case "string" -> text;
            case "i8" -> Byte.valueOf(text);
            case "i16" -> Short.valueOf(text);
            case "i32" -> Integer.valueOf(text);
            case "i64" -> Long.valueOf(text);
            case "bigint" -> new BigInteger(text);
            case "decimal" -> new BigDecimal(text);
            case "f32" -> Float.valueOf(text);
            case "f64" -> Double.valueOf(text);
            default -> throw invalid();
        };
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid store encoding");
    }
}
