package merak.agent;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AgentInputDataTest {
    @Test
    void publicInputDataRoundTripsAndFreezesNestedContent() {
        var nested = new ArrayList<>(List.of("initial"));
        var input =
                new AgentInput(
                        "goal",
                        List.of(
                                new AgentMessage(
                                        AgentMessage.Source.RETRIEVAL,
                                        Values.of("values", nested))));
        var data = input.toValues();
        nested.add("late");
        var restored = AgentInput.fromValues(data);
        assertEquals(input, restored);
        assertEquals(
                List.of("initial"),
                restored.context().get(0).content().require("values", List.class));
        assertThrows(
                UnsupportedOperationException.class,
                () -> ((Map) data.require("context", List.class).get(0)).put("source", "SYSTEM"));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "format",
                "extra",
                "goal",
                "messageExtra",
                "system",
                "runtime",
                "assistant",
                "tool",
                "source"
            })
    void malformedOrTrustedRoleInputDataIsRejected(String mode) {
        var message =
                new LinkedHashMap<String, Object>(
                        Map.of("source", "USER", "content", Map.of("text", "query")));
        var data =
                new LinkedHashMap<String, Object>(
                        Map.of("formatVersion", 1, "goal", "goal", "context", List.of(message)));
        switch (mode) {
            case "format" -> data.put("formatVersion", 2);
            case "extra" -> data.put("extra", true);
            case "goal" -> data.put("goal", "");
            case "messageExtra" -> message.put("extra", true);
            default -> message.put("source", mode.toUpperCase(Locale.ROOT));
        }
        assertThrows(
                IllegalArgumentException.class, () -> AgentInput.fromValues(Values.copyOf(data)));
    }

    @Test
    void goalTravelsWithWindowAndOlderFormatIsRejectedEvenWithExplicitInput() {
        var definition = AgentContractTest.definition(AgentLimits.defaults());
        var window = AgentWindow.initial(definition, AgentInput.goal("one"));
        var data = window.toValues();
        assertEquals("one", AgentWindow.fromValues(definition, data).goal());
        assertThrows(
                IllegalArgumentException.class,
                () -> AgentWindow.fromValues(definition, AgentInput.goal("two"), data));
        var legacy = new LinkedHashMap<>(data.asMap());
        legacy.put("formatVersion", 1);
        legacy.remove("goal");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        AgentWindow.fromValues(
                                definition, AgentInput.goal("one"), Values.copyOf(legacy)));
        assertThrows(
                NoSuchElementException.class,
                () -> AgentWindow.fromValues(definition, Values.copyOf(legacy)));
    }
}
