package merak.agent;

import merak.graph.ConfigurationSchema;
import java.util.*;

final class AgentActionSchema {
    private static final Map<String, Object> OBJECT = Map.of("type", "object");
    private static final Map<String, Object> NAME =
            Map.of(
                    "type",
                    "string",
                    "minLength",
                    1,
                    "maxLength",
                    256,
                    "pattern",
                    "^[A-Za-z0-9_.-]+$");
    private static final Map<String, Object> REFERENCE =
            Map.of("type", "string", "minLength", 1, "maxLength", 256, "pattern", "\\S");
    private static final ConfigurationSchema LEGACY = build(false), PLANS = build(true);

    private AgentActionSchema() {}

    static ConfigurationSchema forPlans(boolean enabled) {
        return enabled ? PLANS : LEGACY;
    }

    private static Map<String, Object> object(Map<String, Object> properties) {
        return Map.of(
                "type",
                "object",
                "required",
                List.copyOf(properties.keySet()),
                "properties",
                properties,
                "additionalProperties",
                false);
    }

    private static Map<String, Object> action(
            int version, String type, Map<String, Object> fields) {
        var properties = new LinkedHashMap<String, Object>();
        properties.put("formatVersion", Map.of("const", version));
        properties.put("type", Map.of("const", type));
        properties.putAll(fields);
        return object(properties);
    }

    private static ConfigurationSchema build(boolean plans) {
        var tool = object(Map.of("type", REFERENCE, "version", REFERENCE));
        var call = object(Map.of("id", NAME, "tool", tool, "arguments", OBJECT));
        var calls = Map.<String, Object>of("type", "array", "items", call, "maxItems", 10000);
        var nonempty = new LinkedHashMap<>(calls);
        nonempty.put("minItems", 1);
        var variants = new ArrayList<Map<String, Object>>();
        variants.add(action(1, "finish", Map.of("output", OBJECT)));
        variants.add(action(1, "continue", Map.of("context", OBJECT)));
        variants.add(action(1, "callTools", Map.of("calls", nonempty)));
        variants.add(
                action(
                        1,
                        "awaitEvent",
                        Map.of(
                                "key",
                                NAME,
                                "calls",
                                calls,
                                "timeoutNanos",
                                Map.of(
                                        "type",
                                        "integer",
                                        "minimum",
                                        1,
                                        "maximum",
                                        Long.MAX_VALUE))));
        variants.add(action(1, "fail", Map.of("code", NAME)));
        if (plans) {
            for (var mode : merak.api.GraphEvolutionMode.values()) {
                var fields = new LinkedHashMap<String, Object>();
                fields.put("operationId", NAME);
                fields.put("mode", Map.of("const", mode.name()));
                fields.put(
                        "expectedTopologyRevision",
                        Map.of("type", "integer", "minimum", 0, "maximum", Long.MAX_VALUE));
                fields.put(
                        "parameters",
                        mode == merak.api.GraphEvolutionMode.PATCH_SCOPE
                                ? Map.of("type", "object", "maxProperties", 0)
                                : OBJECT);
                if (mode == merak.api.GraphEvolutionMode.PATCH_SCOPE)
                    fields.put(
                            "patch",
                            object(
                                    Map.of(
                                            "patchVersion",
                                            Map.of("const", 1),
                                            "operations",
                                            Map.of(
                                                    "type",
                                                    "array",
                                                    "minItems",
                                                    1,
                                                    "items",
                                                    OBJECT))));
                else
                    fields.put(
                            "document",
                            object(
                                    Map.of(
                                            "documentVersion",
                                            Map.of("const", 1),
                                            "graph",
                                            Map.of(
                                                    "type",
                                                    "object",
                                                    "required",
                                                    List.of("schemaVersion"),
                                                    "properties",
                                                    Map.of("schemaVersion", Map.of("const", 1))))));
                variants.add(action(2, "evolveGraph", fields));
            }
        }
        try {
            return ConfigurationSchema.of(
                    new com.fasterxml.jackson.databind.ObjectMapper()
                            .writeValueAsString(
                                    Map.of(
                                            "$schema",
                                            "https://json-schema.org/draft/2020-12/schema",
                                            "oneOf",
                                            variants)));
        } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
            throw new IllegalStateException(failure);
        }
    }
}
