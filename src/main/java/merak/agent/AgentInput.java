package merak.agent;

import java.util.*;

/** 只接受用户/检索/artifact输入；系统规则及工具权限由宿主AgentDefinition固定。 */
public record AgentInput(String goal, List<AgentMessage> context) {
    public AgentInput {
        if (goal == null || goal.isBlank() || goal.length() > 65536)
            throw new IllegalArgumentException("Invalid Agent goal");
        context = List.copyOf(context);
        for (var message : context)
            if (message.source() != AgentMessage.Source.USER
                    && message.source() != AgentMessage.Source.RETRIEVAL
                    && message.source() != AgentMessage.Source.ARTIFACT)
                throw new IllegalArgumentException(
                        "Initial context cannot set trusted runtime roles");
    }

    public static AgentInput goal(String goal) {
        return new AgentInput(goal, List.of());
    }

    public merak.api.Values toValues() {
        return merak.internal.JsonConfiguration.freeze(
                merak.api.Values.copyOf(
                        Map.of(
                                "formatVersion",
                                1,
                                "goal",
                                goal,
                                "context",
                                context.stream()
                                        .map(
                                                message ->
                                                        Map.of(
                                                                "source",
                                                                message.source().name(),
                                                                "content",
                                                                message.content().asMap()))
                                        .toList())));
    }

    public static AgentInput fromValues(merak.api.Values data) {
        data = merak.internal.JsonConfiguration.freeze(data);
        AgentDocuments.fields(data, "formatVersion", "goal", "context");
        if (AgentDocuments.integer(data.get("formatVersion").orElseThrow()).intValueExact() != 1)
            throw new IllegalArgumentException("Unsupported Agent input version");
        var messages = new ArrayList<AgentMessage>();
        for (var raw : data.require("context", List.class)) {
            var row = AgentDocuments.object(raw);
            AgentDocuments.fields(row, "source", "content");
            messages.add(
                    new AgentMessage(
                            AgentMessage.Source.valueOf(row.require("source", String.class)),
                            AgentDocuments.object(row.get("content").orElseThrow())));
        }
        return new AgentInput(data.require("goal", String.class), messages);
    }

    @Override
    public String toString() {
        return "AgentInput{messages=" + context.size() + "}";
    }
}
