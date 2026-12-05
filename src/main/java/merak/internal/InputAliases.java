package merak.internal;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.OptionalInt;

/** 仅显式整数与node.N提供兼容别名；任意命名节点不参与重编号。 */
public final class InputAliases {
    private InputAliases() {}

    public static OptionalInt index(String name) {
        String value = name.startsWith("node.") ? name.substring(5) : name;
        try {
            return OptionalInt.of(Integer.parseInt(value));
        } catch (NumberFormatException ignored) {
            return OptionalInt.empty();
        }
    }

    public static Map<Integer, String> indexes(Iterable<String> names) {
        Map<Integer, String> aliases = new LinkedHashMap<>();
        for (String name : names) {
            OptionalInt index = index(name);
            if (index.isPresent()) {
                String previous = aliases.putIfAbsent(index.getAsInt(), name);
                if (previous != null)
                    throw new IllegalArgumentException(
                            "Ambiguous integer input alias: " + previous + " and " + name);
            }
        }
        return Collections.unmodifiableMap(aliases);
    }
}
