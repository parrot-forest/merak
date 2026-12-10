package merak.agent;

import merak.api.Values;
import merak.graph.TaskReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentActionCodecTest {
    @Test
    void allFiveActionsRoundTripAsDataAndJsonIncludingGenericEventWait() {
        var call =
                new ToolCall(
                        "c1",
                        new TaskReference("lookup", "1"),
                        Values.of("query", List.of("first", "第二")));
        for (var action :
                List.of(
                        new AgentAction.Finish(Values.of("answer", 42)),
                        new AgentAction.Continue(Values.of("state", true)),
                        new AgentAction.CallTools(List.of(call)),
                        new AgentAction.AwaitEvent(
                                "approval", List.of(call), Duration.ofMillis(100)),
                        new AgentAction.AwaitEvent("external", List.of(), Duration.ofNanos(1)),
                        new AgentAction.Fail("declined"))) {
            assertEquals(action, AgentActionCodec.fromValues(AgentActionCodec.toValues(action)));
            assertEquals(action, AgentActionCodec.fromJson(AgentActionCodec.toJson(action)));
            for (int previous : List.of(1, 2)) {
                var historical = new LinkedHashMap<>(AgentActionCodec.toValues(action).asMap());
                historical.put("formatVersion", previous);
                var rejected = Values.copyOf(historical);
                assertThrows(
                        IllegalArgumentException.class,
                        () -> AgentActionCodec.fromValues(rejected));
                assertThrows(
                        IllegalArgumentException.class,
                        () -> AgentActionCodec.schema(true).validateAndFreeze(rejected));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "[]",
                "null",
                "",
                "{\"formatVersion\":2,\"type\":\"finish\",\"output\":{}}",
                "{\"formatVersion\":3.0,\"type\":\"finish\",\"output\":{}}",
                "{\"formatVersion\":3,\"type\":\"unknown\"}",
                "{\"formatVersion\":3,\"type\":\"finish\",\"output\":{},\"factory\":\"x\"}",
                "{\"formatVersion\":3,\"type\":\"finish\",\"output\":{}} {}",
                "{\"formatVersion\":3,\"type\":\"fail\",\"type\":\"finish\",\"output\":{}}",
                "{\"formatVersion\":3,\"type\":\"finish\",\"output\":{\"a\":1,\"a\":2}}",
                "{\"formatVersion\":3,\"type\":\"continue\",\"context\":null}",
                "{\"formatVersion\":3,\"type\":\"callTools\",\"calls\":[]}",
                "{\"formatVersion\":3,\"type\":\"callTools\",\"calls\":[{\"id\":\"c\",\"tool\":{\"type\":\"t\"},\"arguments\":{}}]}",
                "{\"formatVersion\":3,\"type\":\"callTools\",\"calls\":[{\"id\":\"c\",\"tool\":{\"type\":\"t\",\"version\":\"1\",\"latest\":true},\"arguments\":{}}]}",
                "{\"formatVersion\":3,\"type\":\"awaitEvent\",\"key\":\"e\",\"calls\":[],\"timeoutNanos\":0}",
                "{\"formatVersion\":3,\"type\":\"awaitEvent\",\"key\":\"e\",\"calls\":[],\"timeoutNanos\":1.5}",
                "{\"formatVersion\":3,\"type\":\"awaitEvent\",\"key\":\"e\",\"calls\":[],\"timeoutNanos\":9223372036854775808}",
                "{\"formatVersion\":3,\"type\":\"fail\",\"code\":\"bad code\"}"
            })
    void invalidActionsFailBeforeExecution(String json) {
        assertThrows(IllegalArgumentException.class, () -> AgentActionCodec.fromJson(json));
    }

    @Test
    void recursiveAndHugeDocumentsAreBounded() {
        String deep =
                "{\"formatVersion\":3,\"type\":\"finish\",\"output\":{\"a\":"
                        + "[".repeat(70)
                        + "0"
                        + "]".repeat(70)
                        + "}}";
        assertThrows(IllegalArgumentException.class, () -> AgentActionCodec.fromJson(deep));
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentActionCodec.fromJson(" ".repeat(1_048_577)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentActionCodec.fromJson(
                                "{\"formatVersion\":3,\"type\":\"finish\",\"output\":{\"text\":\""
                                        + "x".repeat(65_537)
                                        + "\"}}"));
    }

    @Test
    void duplicateCallIdsCannotBeSmuggledThroughJson() {
        String call =
                "{\"id\":\"same\",\"tool\":{\"type\":\"lookup\",\"version\":\"1\"},\"arguments\":{}}";
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentActionCodec.fromJson(
                                "{\"formatVersion\":3,\"type\":\"callTools\",\"calls\":["
                                        + call
                                        + ","
                                        + call
                                        + "]}"));
    }
}
