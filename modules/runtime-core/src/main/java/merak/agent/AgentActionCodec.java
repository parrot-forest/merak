package merak.agent;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import merak.api.Values;
import merak.graph.TaskReference;
import merak.internal.JsonConfiguration;
import java.time.Duration;
import java.util.*;

/** 有界、严格字段的动作数据格式；不使用Jackson多态类型或反射构造业务对象。 */
public final class AgentActionCodec {
    private static final int MAX_BYTES = 1_048_576;
    private static final JsonMapper JSON =
            JsonMapper.builder(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxDocumentLength(MAX_BYTES)
                                                    .maxNestingDepth(64)
                                                    .maxStringLength(65_536)
                                                    .maxNumberLength(128)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .build();

    private AgentActionCodec() {}

    public static Values toValues(AgentAction action) {
        var data = new LinkedHashMap<String, Object>();
        data.put("formatVersion", 3);
        if (action instanceof AgentAction.Finish finish) {
            data.put("type", "finish");
            data.put("output", finish.output().asMap());
        } else if (action instanceof AgentAction.Continue next) {
            data.put("type", "continue");
            data.put("context", next.context().asMap());
        } else if (action instanceof AgentAction.CallTools tools) {
            data.put("type", "callTools");
            data.put("calls", calls(tools.calls()));
        } else if (action instanceof AgentAction.AwaitEvent wait) {
            data.put("type", "awaitEvent");
            data.put("key", wait.key());
            data.put("calls", calls(wait.calls()));
            data.put("timeoutNanos", wait.timeout().toNanos());
        } else if (action instanceof AgentAction.Fail fail) {
            data.put("type", "fail");
            data.put("code", fail.code());
        } else if (action instanceof AgentAction.EvolveGraph evolution) {
            var plan = evolution.plan();
            data.put("type", "evolveGraph");
            data.put("operationId", plan.operationId());
            data.put("mode", plan.mode().name());
            data.put("expectedTopologyRevision", plan.expectedTopologyRevision());
            data.put("parameters", plan.parameters().asMap());
            if (plan.patch() == null) data.put("document", plan.document().toValues().asMap());
            else data.put("patch", plan.patch().toValues().asMap());
        } else throw invalid();
        var result = JsonConfiguration.freeze(Values.copyOf(data));
        AgentData.bytes(result.asMap(), MAX_BYTES);
        return result;
    }

    private static List<Map<String, Object>> calls(List<ToolCall> calls) {
        return calls.stream()
                .map(
                        call ->
                                Map.<String, Object>of(
                                        "id",
                                        call.id(),
                                        "tool",
                                        Map.of(
                                                "type",
                                                call.tool().type(),
                                                "version",
                                                call.tool().version()),
                                        "arguments",
                                        call.arguments().asMap()))
                .toList();
    }

    public static AgentAction fromValues(Values value) {
        var data = JsonConfiguration.freeze(value).asMap();
        AgentData.bytes(data, MAX_BYTES);
        String type = text(data, "type");
        if (!(data.get("formatVersion") instanceof Integer version) || version != 3)
            throw invalid();
        return switch (type) {
            case "finish" -> {
                fields(data, "formatVersion", "type", "output");
                yield new AgentAction.Finish(values(data.get("output")));
            }
            case "continue" -> {
                fields(data, "formatVersion", "type", "context");
                yield new AgentAction.Continue(values(data.get("context")));
            }
            case "callTools" -> {
                fields(data, "formatVersion", "type", "calls");
                yield new AgentAction.CallTools(readCalls(data.get("calls")));
            }
            case "awaitEvent" -> {
                fields(data, "formatVersion", "type", "key", "calls", "timeoutNanos");
                Object timeout = data.get("timeoutNanos");
                if (!(timeout instanceof Integer) && !(timeout instanceof Long)) throw invalid();
                yield new AgentAction.AwaitEvent(
                        text(data, "key"),
                        readCalls(data.get("calls")),
                        Duration.ofNanos(((Number) timeout).longValue()));
            }
            case "fail" -> {
                fields(data, "formatVersion", "type", "code");
                yield new AgentAction.Fail(text(data, "code"));
            }
            case "evolveGraph" -> {
                var mode = merak.api.GraphEvolutionMode.valueOf(text(data, "mode"));
                boolean patch = mode == merak.api.GraphEvolutionMode.PATCH_SCOPE;
                fields(
                        data,
                        "formatVersion",
                        "type",
                        "operationId",
                        "mode",
                        "expectedTopologyRevision",
                        "parameters",
                        patch ? "patch" : "document");
                Object revision = data.get("expectedTopologyRevision");
                if (!(revision instanceof Integer) && !(revision instanceof Long)) throw invalid();
                yield new AgentAction.EvolveGraph(
                        new merak.api.GraphEvolutionRequest(
                                text(data, "operationId"),
                                mode,
                                ((Number) revision).longValue(),
                                patch
                                        ? null
                                        : merak.graph.GraphDocument.fromValues(
                                                values(data.get("document"))),
                                values(data.get("parameters")),
                                patch ? merak.graph.GraphPatch.of(values(data.get("patch"))) : null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null));
            }
            default -> throw invalid();
        };
    }

    private static List<ToolCall> readCalls(Object raw) {
        if (!(raw instanceof List<?> rows) || rows.size() > 10000) throw invalid();
        var result = new ArrayList<ToolCall>();
        for (Object row : rows) {
            var call = values(row).asMap();
            fields(call, "id", "tool", "arguments");
            var tool = values(call.get("tool")).asMap();
            fields(tool, "type", "version");
            result.add(
                    new ToolCall(
                            text(call, "id"),
                            new TaskReference(text(tool, "type"), text(tool, "version")),
                            values(call.get("arguments"))));
        }
        return List.copyOf(result);
    }

    private static Values values(Object raw) {
        if (!(raw instanceof Map<?, ?> map)) throw invalid();
        var result = new LinkedHashMap<String, Object>();
        for (var entry : map.entrySet()) {
            if (!(entry.getKey() instanceof String key) || entry.getValue() == null)
                throw invalid();
            result.put(key, entry.getValue());
        }
        return JsonConfiguration.freeze(Values.copyOf(result));
    }

    private static void fields(Map<String, Object> data, String... allowed) {
        if (!data.keySet().equals(Set.of(allowed))) throw invalid();
    }

    private static String text(Map<String, Object> data, String key) {
        if (!(data.get(key) instanceof String text)) throw invalid();
        return text;
    }

    public static String toJson(AgentAction action) {
        try {
            return JSON.writeValueAsString(toValues(action).asMap());
        } catch (java.io.IOException error) {
            throw new IllegalArgumentException("Invalid Agent action JSON", error);
        }
    }

    public static AgentAction fromJson(String json) {
        Objects.requireNonNull(json, "json");
        if (json.length() > MAX_BYTES
                || json.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > MAX_BYTES)
            throw invalid();
        try {
            var tree = JSON.readTree(json);
            if (tree == null || !tree.isObject()) throw invalid();
            return fromValues(values(JSON.convertValue(tree, Object.class)));
        } catch (java.io.IOException error) {
            throw new IllegalArgumentException("Invalid Agent action JSON", error);
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid Agent action document");
    }

    /** 只描述动作数据；具体图节点和能力仍由原严格图解析器及宿主策略校验。 */
    public static merak.graph.ConfigurationSchema schema(boolean graphPlans) {
        return AgentActionSchema.forPlans(graphPlans);
    }
}
