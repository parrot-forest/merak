package merak.agent;

import merak.api.Values;
import merak.internal.JsonConfiguration;
import java.util.*;

/** 控制数据只接受有界JSON；规范摘要对对象键排序，同时保留数字类型。 */
final class AgentData {
    private AgentData() {}

    static void identifier(String value, String field) {
        if (value == null || value.length() > 256 || !value.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid " + field);
    }

    static int bytes(Object value, int maximum) {
        return merak.internal.ExpansionValues.bytes(value, maximum);
    }

    static String hash(Values values) {
        return JsonConfiguration.fingerprint(
                Values.copyOf(sorted(JsonConfiguration.freeze(values).asMap())));
    }

    private static Map<String, Object> sorted(Map<?, ?> values) {
        var sorted = new TreeMap<String, Object>();
        values.forEach((key, value) -> sorted.put((String) key, canonical(value)));
        return sorted;
    }

    private static Object canonical(Object value) {
        if (value instanceof Map<?, ?> map) return sorted(map);
        if (value instanceof List<?> list) return list.stream().map(AgentData::canonical).toList();
        return value;
    }
}
