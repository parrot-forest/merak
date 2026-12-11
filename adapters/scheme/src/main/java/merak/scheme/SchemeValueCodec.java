package merak.scheme;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import merak.api.Values;
import parrot.lang.scheme.Value;

/** Bidirectional lossless conversion between Scheme {@link Value}, Merak {@link Values}, and JSON. */
public final class SchemeValueCodec {
  public static final int MAX_DEPTH = 64;
  public static final Value.Sym NULL_SYMBOL = new Value.Sym("null");
  private static final ObjectMapper MAPPER = new ObjectMapper();

  private SchemeValueCodec() {}

  public static Value toScheme(Object javaValue) {
    return toScheme(javaValue, 0, true);
  }

  public static Value toSchemeJsonStyle(Object javaValue) {
    return toScheme(javaValue, 0, false);
  }

  private static Value toScheme(Object javaValue, int depth, boolean symbolKeys) {
    if (depth > MAX_DEPTH) {
      throw new IllegalArgumentException("Value nesting exceeds maximum depth " + MAX_DEPTH);
    }
    if (javaValue == null) return NULL_SYMBOL;
    if (javaValue instanceof Value v) return v;
    if (javaValue instanceof Values values) return toScheme(values.asMap(), depth, symbolKeys);
    if (javaValue instanceof Boolean b) return Value.bool(b);
    if (javaValue instanceof Integer i) return new Value.Int(i.longValue());
    if (javaValue instanceof Long l) return new Value.Int(l);
    if (javaValue instanceof BigInteger bi) return new Value.Int(bi);
    if (javaValue instanceof Number n) return new Value.Real(n.doubleValue());
    if (javaValue instanceof String s) return new Value.Str(s, false);
    if (javaValue instanceof byte[] bytes) return new Value.Bytes(bytes.clone(), false);
    if (javaValue instanceof Map<?, ?> map) {
      List<Value> entries = new ArrayList<>(map.size());
      for (Map.Entry<?, ?> e : map.entrySet()) {
        String key = String.valueOf(e.getKey());
        Value keyVal = symbolKeys ? new Value.Sym(key) : new Value.Str(key, false);
        entries.add(new Value.Pair(keyVal, toScheme(e.getValue(), depth + 1, symbolKeys), false));
      }
      return Value.list(entries, false);
    }
    if (javaValue instanceof Iterable<?> iterable) {
      List<Value> items = new ArrayList<>();
      for (Object item : iterable) items.add(toScheme(item, depth + 1, symbolKeys));
      return symbolKeys ? Value.list(items, false) : new Value.Vec(items, false);
    }
    return new Value.Str(String.valueOf(javaValue), false);
  }

  public static Object toJava(Value value) {
    return toJava(value, 0);
  }

  private static Object toJava(Value value, int depth) {
    if (depth > MAX_DEPTH) {
      throw new IllegalArgumentException("Scheme nesting exceeds maximum depth " + MAX_DEPTH);
    }
    if (value == null || value == Value.UNSPECIFIED) return null;
    if (value instanceof Value.Bool b) return b.value;
    if (value instanceof Value.Str s) return s.text();
    if (value instanceof Value.Sym sym) return "null".equals(sym.name) ? null : sym.name;
    if (value instanceof Value.Int num) {
      return num.value.bitLength() <= 63 ? num.value.longValue() : num.value;
    }
    if (value instanceof Value.Real r) return r.value;
    if (value instanceof Value.Rat rat) {
      return rat.numerator.doubleValue() / rat.denominator.doubleValue();
    }
    if (value instanceof Value.Bytes bytes) {
      byte[] out = new byte[bytes.length()];
      for (int i = 0; i < out.length; i++) out[i] = (byte) bytes.ref(i);
      return out;
    }
    if (value instanceof Value.Vec vec) {
      List<Object> list = new ArrayList<>(vec.length());
      for (int i = 0; i < vec.length(); i++) list.add(toJava(vec.ref(i), depth + 1));
      return list;
    }
    if (value == Value.NIL) return Map.of();
    if (value instanceof Value.Pair) {
      if (isAlist(value)) {
        Map<String, Object> map = new LinkedHashMap<>();
        Value cursor = value;
        while (cursor instanceof Value.Pair pair) {
          Value.Pair entry = (Value.Pair) pair.car();
          map.put(asKey(entry.car()), toJava(entry.cdr(), depth + 1));
          cursor = pair.cdr();
        }
        return map;
      }
      List<Object> list = new ArrayList<>();
      Value cursor = value;
      while (cursor instanceof Value.Pair pair) {
        list.add(toJava(pair.car(), depth + 1));
        cursor = pair.cdr();
      }
      if (cursor != Value.NIL) list.add(toJava(cursor, depth + 1));
      return list;
    }
    return value.toString();
  }

  @SuppressWarnings("unchecked")
  public static Map<String, Object> toMap(Value value) {
    if (value == null || value == Value.NIL || value == Value.FALSE) return new LinkedHashMap<>();
    if (!isAlist(value)) {
      throw new IllegalArgumentException("Expected Scheme alist, got: " + value);
    }
    Object converted = toJava(value, 0);
    return converted instanceof Map<?, ?> m
        ? new LinkedHashMap<>((Map<String, Object>) m)
        : new LinkedHashMap<>();
  }

  public static Values toValues(Value value) {
    Map<String, Object> raw = toMap(value);
    Map<String, Object> nonNull = new LinkedHashMap<>();
    raw.forEach((k, v) -> {
      if (v != null) nonNull.put(k, v);
    });
    return Values.copyOf(nonNull);
  }

  public static Value jsonToScheme(String json) {
    try {
      JsonNode root = MAPPER.readTree(json);
      return jsonNodeToScheme(root, 0);
    } catch (Exception error) {
      throw new IllegalArgumentException("Invalid JSON: " + error.getMessage(), error);
    }
  }

  private static Value jsonNodeToScheme(JsonNode node, int depth) {
    if (depth > MAX_DEPTH) {
      throw new IllegalArgumentException("JSON nesting exceeds maximum depth " + MAX_DEPTH);
    }
    if (node == null || node.isNull()) return NULL_SYMBOL;
    if (node.isBoolean()) return Value.bool(node.asBoolean());
    if (node.isIntegralNumber()) return new Value.Int(node.bigIntegerValue());
    if (node.isFloatingPointNumber()) return new Value.Real(node.doubleValue());
    if (node.isTextual()) return new Value.Str(node.asText(), false);
    if (node.isArray()) {
      List<Value> items = new ArrayList<>(node.size());
      for (JsonNode child : node) items.add(jsonNodeToScheme(child, depth + 1));
      return new Value.Vec(items, false);
    }
    if (node.isObject()) {
      List<Value> entries = new ArrayList<>();
      var fields = node.fields();
      while (fields.hasNext()) {
        var f = fields.next();
        entries.add(
            new Value.Pair(
                new Value.Str(f.getKey(), false),
                jsonNodeToScheme(f.getValue(), depth + 1),
                false));
      }
      return Value.list(entries, false);
    }
    return new Value.Str(node.asText(), false);
  }

  public static String schemeToJson(Value value) {
    try {
      return MAPPER.writeValueAsString(toJava(value, 0));
    } catch (Exception error) {
      throw new IllegalArgumentException("Failed to encode Scheme value as JSON: " + error.getMessage(), error);
    }
  }

  public static String asKey(Value value) {
    if (value instanceof Value.Sym sym) return sym.name;
    if (value instanceof Value.Str str) return str.text();
    throw new IllegalArgumentException("Expected symbol or string key, got: " + value);
  }

  public static boolean isAlist(Value value) {
    if (!(value instanceof Value.Pair)) return false;
    Value cursor = value;
    while (cursor instanceof Value.Pair pair) {
      if (!(pair.car() instanceof Value.Pair entry)) return false;
      if (!(entry.car() instanceof Value.Sym || entry.car() instanceof Value.Str)) return false;
      cursor = pair.cdr();
    }
    return cursor == Value.NIL;
  }
}
