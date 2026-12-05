package merak.graph;

import java.util.Objects;

/** 显式值来源；key为null表示Values默认槽，不解释脚本或对象属性路径。 */
public record ValueReference(Source source, String node, String key) {
    public enum Source {
        PARAMETER,
        NODE_OUTPUT,
        NODE_RESULT,
        LOCAL_OUTPUT,
        LOCAL_RESULT
    }

    public ValueReference {
        Objects.requireNonNull(source, "source");
        boolean external = source == Source.NODE_OUTPUT || source == Source.NODE_RESULT;
        if (external ? node == null || node.isBlank() : node != null)
            throw new IllegalArgumentException("Invalid binding node reference");
        if (key != null && key.length() > 65_536)
            throw new IllegalArgumentException("Binding key limit exceeded");
    }

    public static ValueReference parameter(String key) {
        return new ValueReference(Source.PARAMETER, null, key);
    }

    public static ValueReference output(String node, String key) {
        return new ValueReference(Source.NODE_OUTPUT, node, key);
    }

    public static ValueReference result(String node, String key) {
        return new ValueReference(Source.NODE_RESULT, node, key);
    }

    public static ValueReference localOutput(String key) {
        return new ValueReference(Source.LOCAL_OUTPUT, null, key);
    }

    public static ValueReference localResult(String key) {
        return new ValueReference(Source.LOCAL_RESULT, null, key);
    }

    public boolean external() {
        return source == Source.NODE_OUTPUT || source == Source.NODE_RESULT;
    }

    public boolean local() {
        return source == Source.LOCAL_OUTPUT || source == Source.LOCAL_RESULT;
    }
}
