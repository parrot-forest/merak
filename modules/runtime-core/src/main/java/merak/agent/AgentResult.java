package merak.agent;

import merak.api.Values;
import java.util.Map;
import java.util.Objects;

/** 成功Agent的显式输出和公开用量；未知用量不被转换为零。 */
public record AgentResult(Values output, AgentUsage usage, long droppedContextMessages) {
    public static final String RESULT_KEY = "agent";

    public AgentResult {
        output = merak.internal.JsonConfiguration.freeze(output);
        Objects.requireNonNull(usage, "usage");
        if (droppedContextMessages < 0)
            throw new IllegalArgumentException("Invalid context drop count");
    }

    public Values toValues() {
        return merak.internal.JsonConfiguration.freeze(
                Values.of(
                        RESULT_KEY,
                        Map.of(
                                "formatVersion",
                                1,
                                "output",
                                output.asMap(),
                                "usage",
                                AgentDocuments.usage(usage),
                                "droppedContextMessages",
                                droppedContextMessages)));
    }

    public static AgentResult from(Values result) {
        var data = AgentDocuments.object(result.get(RESULT_KEY).orElseThrow());
        AgentDocuments.fields(data, "formatVersion", "output", "usage", "droppedContextMessages");
        if (!Integer.valueOf(1).equals(data.get("formatVersion").orElseThrow()))
            throw new IllegalArgumentException("Unsupported Agent result version");
        return new AgentResult(
                AgentDocuments.object(data.get("output").orElseThrow()),
                AgentDocuments.usage(data.get("usage").orElseThrow()),
                AgentDocuments.integer(data.get("droppedContextMessages").orElseThrow())
                        .longValueExact());
    }
}
