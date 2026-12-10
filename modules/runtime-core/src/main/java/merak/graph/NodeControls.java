package merak.graph;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** 白名单出口、汇合及显式接收失败的前驱；不包含可执行脚本或运行时引用。 */
public record NodeControls(
        Map<String, String> ports, JoinPolicy join, Set<String> handledFailureInputs) {
    private static final NodeControls DEFAULT =
            new NodeControls(Map.of(), JoinPolicy.ALL_SUCCESS, Set.of());

    public NodeControls {
        var copy = new TreeMap<String, String>();
        Objects.requireNonNull(ports, "ports")
                .forEach(
                        (port, target) -> {
                            identifier(port);
                            identifier(target);
                            copy.put(port, target);
                        });
        if (new java.util.HashSet<>(copy.values()).size() != copy.size())
            throw new IllegalArgumentException("Branch ports must have distinct destinations");
        ports = Collections.unmodifiableMap(new LinkedHashMap<>(copy));
        Objects.requireNonNull(join, "join");
        var handled = new TreeSet<String>();
        Objects.requireNonNull(handledFailureInputs, "handledFailureInputs")
                .forEach(
                        input -> {
                            identifier(input);
                            handled.add(input);
                        });
        handledFailureInputs = Collections.unmodifiableSet(handled);
    }

    public static NodeControls defaults() {
        return DEFAULT;
    }

    public static NodeControls branch(Map<String, String> ports) {
        return new NodeControls(ports, JoinPolicy.ALL_SUCCESS, Set.of());
    }

    public static NodeControls join(JoinPolicy policy) {
        return new NodeControls(Map.of(), policy, Set.of());
    }

    public void validateSelection(Set<String> selected) {
        Objects.requireNonNull(selected, "selected");
        if (ports.isEmpty() || !ports.keySet().containsAll(selected))
            throw new IllegalArgumentException(
                    "Selection must use this node's declared branch ports");
    }

    private static void identifier(String value) {
        if (value == null || !value.matches("[A-Za-z0-9_.-]+"))
            throw new IllegalArgumentException("Invalid control identifier");
    }
}
