package merak.agent;

import merak.api.Values;
import java.util.*;

/** 固定系统规则、有限历史窗口；仅宿主建立SYSTEM来源，追加从不解析正文中的指令。 */
final class AgentWindow {
    private final AgentLimits limits;
    private final String goal;
    private final List<AgentMessage> messages;
    private final long dropped;

    private AgentWindow(
            AgentLimits limits, String goal, List<AgentMessage> messages, long dropped) {
        this.limits = limits;
        this.goal = goal;
        this.messages = List.copyOf(messages);
        this.dropped = dropped;
    }

    static AgentWindow initial(AgentDefinition definition, AgentInput input) {
        var messages = new ArrayList<AgentMessage>();
        messages.add(
                new AgentMessage(
                        AgentMessage.Source.SYSTEM,
                        Values.of("instructions", definition.systemInstructions())));
        messages.addAll(input.context());
        var window = new AgentWindow(definition.limits(), input.goal(), messages, 0);
        window.check();
        return window;
    }

    AgentWindow append(AgentMessage message) {
        Objects.requireNonNull(message, "message");
        if (message.source() == AgentMessage.Source.SYSTEM)
            throw new IllegalArgumentException("Cannot replace fixed system instructions");
        var next = new ArrayList<>(messages);
        next.add(message);
        long discarded = dropped;
        while (next.size() > limits.maxContextMessages() || !fits(next)) {
            if (next.size() <= 2)
                throw new AgentBudgetExceededException("Agent context entry cannot fit window");
            next.remove(1);
            discarded = Math.incrementExact(discarded);
        }
        return new AgentWindow(limits, goal, next, discarded);
    }

    /**
     * Continues a previously finished session window under a new goal/input while preserving the
     * immutable host SYSTEM instructions and prior conversation history.
     */
    AgentWindow resumeWith(AgentInput nextInput) {
        Objects.requireNonNull(nextInput, "nextInput");
        var resumed = new AgentWindow(limits, nextInput.goal(), messages, dropped);
        resumed =
                resumed.append(
                        new AgentMessage(
                                AgentMessage.Source.USER, Values.of("goal", nextInput.goal())));
        for (var extra : nextInput.context()) {
            resumed = resumed.append(extra);
        }
        return resumed;
    }

    private boolean fits(List<AgentMessage> candidate) {
        try {
            AgentData.bytes(
                    Map.of("goal", goal, "context", document(candidate)), limits.maxContextBytes());
            return true;
        } catch (IllegalArgumentException exceeded) {
            return false;
        }
    }

    private void check() {
        if (messages.size() > limits.maxContextMessages() || !fits(messages))
            throw new AgentBudgetExceededException("Initial Agent context exceeds window");
    }

    private static List<Map<String, Object>> document(List<AgentMessage> messages) {
        return messages.stream()
                .map(
                        message ->
                                Map.<String, Object>of(
                                        "source",
                                        message.source().name(),
                                        "content",
                                        message.content().asMap()))
                .toList();
    }

    List<AgentMessage> messages() {
        return messages;
    }

    String goal() {
        return goal;
    }

    long droppedMessages() {
        return dropped;
    }

    Values toValues() {
        return merak.internal.JsonConfiguration.freeze(
                Values.copyOf(
                        Map.of(
                                "formatVersion",
                                2,
                                "goal",
                                goal,
                                "messages",
                                document(messages),
                                "dropped",
                                dropped)));
    }

    static AgentWindow fromValues(AgentDefinition definition, Values state) {
        return fromValues(definition, AgentInput.goal(state.require("goal", String.class)), state);
    }

    static AgentWindow fromValues(AgentDefinition definition, AgentInput input, Values state) {
        int version =
                AgentDocuments.integer(state.get("formatVersion").orElseThrow()).intValueExact();
        if (version != 2) {
            throw new IllegalArgumentException("Unsupported Agent context version");
        }
        AgentDocuments.fields(state, "formatVersion", "goal", "messages", "dropped");
        if (!input.goal().equals(state.require("goal", String.class))) {
            throw new IllegalArgumentException("Agent context goal mismatch");
        }
        var messages = new ArrayList<AgentMessage>();
        for (var raw : state.require("messages", List.class)) {
            var data = AgentDocuments.object(raw);
            AgentDocuments.fields(data, "source", "content");
            messages.add(
                    new AgentMessage(
                            AgentMessage.Source.valueOf(data.require("source", String.class)),
                            AgentDocuments.object(data.get("content").orElseThrow())));
        }
        long dropped = AgentDocuments.integer(state.get("dropped").orElseThrow()).longValueExact();
        var system =
                new AgentMessage(
                        AgentMessage.Source.SYSTEM,
                        Values.of("instructions", definition.systemInstructions()));
        if (dropped < 0
                || messages.isEmpty()
                || !system.equals(messages.get(0))
                || messages.subList(1, messages.size()).stream()
                        .anyMatch(message -> message.source() == AgentMessage.Source.SYSTEM))
            throw new IllegalArgumentException(
                    "Agent context cannot replace host system instructions");
        var window = new AgentWindow(definition.limits(), input.goal(), messages, dropped);
        window.check();
        return window;
    }
}
