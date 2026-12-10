package merak.graph;

import merak.api.*;
import merak.internal.ExpansionValues;
import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class FanOutDefinitionTest {
    @Test
    void requestsFreezeNestedInputAndDefaultSlotAndDoNotRetainMutableContainers() {
        var nested = new ArrayList<>(List.of(1, 2));
        var defaults = new ArrayList<>(List.of("d"));
        var mutable = new merak.core.base.ValueMap();
        mutable.setObject("nested", nested);
        mutable.setObject(defaults);
        var item = new FanOutItem("key", Values.from(mutable));
        var items = new ArrayList<>(List.of(item));
        var request = new FanOutRequest("children", items);
        nested.add(3);
        defaults.add("changed");
        items.clear();
        assertEquals(
                List.of(1, 2), request.items().get(0).parameters().require("nested", List.class));
        assertEquals(List.of("d"), item.parameters().defaultValue());
        assertThrows(
                UnsupportedOperationException.class,
                () -> item.parameters().require("nested", List.class).clear());
        assertThrows(UnsupportedOperationException.class, () -> request.items().clear());
        assertEquals(item.parameters(), ExpansionValues.freeze(item.parameters()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new FanOutItem("bad", Values.of("object", new Object())));
        assertThrows(IllegalArgumentException.class, () -> new FanOutItem(" ", Values.empty()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new FanOutItem("x".repeat(257), Values.empty()));
        assertThrows(
                IllegalArgumentException.class, () -> new FanOutRequest("bad/name", List.of()));
    }

    @Test
    void limitsAndDefinitionMetadataAreValidatedWithoutCallingChildFactories() {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "child",
                                List.of(),
                                () -> {
                                    throw new AssertionError("Factory executed");
                                })
                        .build();
        var definition =
                new FanOutDefinition(
                        "children",
                        graph,
                        FanOutLimits.defaults(),
                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE);
        assertSame(graph, definition.graph());
        assertEquals(1024, definition.limits().maxChildren());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new FanOutDefinition(
                                "bad/name",
                                graph,
                                FanOutLimits.defaults(),
                                FanOutDefinition.FailurePolicy.FAIL_FAST,
                                merak.graph.FanOutDefinition.ResultMode.AGGREGATE));
        assertThrows(IllegalArgumentException.class, () -> new FanOutLimits(-1, 1, 1, 1, 2, 2));
        assertThrows(IllegalArgumentException.class, () -> new FanOutLimits(1, -1, 1, 1, 2, 2));
        assertThrows(IllegalArgumentException.class, () -> new FanOutLimits(1, 1, 0, 1, 2, 2));
        assertThrows(IllegalArgumentException.class, () -> new FanOutLimits(1, 1, 1, 0, 2, 2));
        assertThrows(IllegalArgumentException.class, () -> new FanOutLimits(1, 1, 1, 1, 1, 2));
        assertThrows(IllegalArgumentException.class, () -> new FanOutLimits(1, 1, 1, 1, 2, 1));
    }
}
