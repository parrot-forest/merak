package merak.graph;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import merak.api.Task;
import merak.api.Values;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/** Strict JSON graph parser. Only registered task names are accepted; no reflective class loading. */
public final class JsonGraphParser {
    private final TaskRegistry registry;
    private final ObjectMapper mapper = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    public JsonGraphParser(TaskRegistry registry) { this.registry = Objects.requireNonNull(registry, "registry"); }

    public ActorAgentGraph parse(String json) {
        try {
            JsonNode root = mapper.readTree(Objects.requireNonNull(json, "json"));
            fields(root, Set.of("nodes"));
            JsonNode nodes = root.get("nodes");
            array(nodes, "nodes");
            ActorAgentGraph.Builder graph = ActorAgentGraph.builder();
            for (JsonNode node : nodes) {
                fields(node, Set.of("id", "dependsOn", "tasks"));
                String id = text(node.get("id"), "id");
                List<String> dependencies = new ArrayList<>();
                if (node.has("dependsOn")) {
                    array(node.get("dependsOn"), "dependsOn");
                    node.get("dependsOn").forEach(value -> dependencies.add(text(value, "dependency")));
                }
                JsonNode tasks = node.get("tasks");
                array(tasks, "tasks");
                List<Supplier<? extends Task>> pipeline = new ArrayList<>();
                for (JsonNode task : tasks) {
                    fields(task, Set.of("type", "config"));
                    String type = text(task.get("type"), "type");
                    Values configuration = Values.empty();
                    if (task.has("config")) {
                        if (!task.get("config").isObject()) throw new IllegalArgumentException("config must be an object");
                        Map<String, Object> values = mapper.convertValue(task.get("config"), new TypeReference<>() { });
                        Map<String, Object> frozen = new LinkedHashMap<>();
                        values.forEach((key, value) -> frozen.put(key, freeze(value)));
                        configuration = Values.copyOf(frozen);
                    }
                    pipeline.add(registry.resolve(type, configuration));
                }
                @SuppressWarnings({"unchecked", "rawtypes"})
                Supplier<? extends Task>[] factories = pipeline.toArray(new Supplier[0]);
                graph.node(id, dependencies, factories);
            }
            return graph.build();
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid graph JSON", e);
        }
    }

    private static void array(JsonNode node, String field) {
        if (node == null || !node.isArray()) throw new IllegalArgumentException(field + " must be an array");
    }
    private static Object freeze(Object value) {
        if (value == null) throw new IllegalArgumentException("config values must not be null");
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> copy = new LinkedHashMap<>();
            map.forEach((key, child) -> copy.put((String) key, freeze(child)));
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?> list) return list.stream().map(JsonGraphParser::freeze).toList();
        return value;
    }
    private static String text(JsonNode node, String field) {
        if (node == null || !node.isTextual() || node.textValue().isBlank()) {
            throw new IllegalArgumentException(field + " must be a nonblank string");
        }
        return node.textValue();
    }
    private static void fields(JsonNode node, Set<String> allowed) {
        if (node == null || !node.isObject()) throw new IllegalArgumentException("Expected a JSON object");
        Set<String> names = new HashSet<>();
        node.fieldNames().forEachRemaining(names::add);
        names.removeAll(allowed);
        if (!names.isEmpty()) throw new IllegalArgumentException("Unknown fields: " + names);
    }
}
