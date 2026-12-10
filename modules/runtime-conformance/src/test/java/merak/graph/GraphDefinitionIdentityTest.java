package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class GraphDefinitionIdentityTest {
    private static ActorAgentGraph graph(Values configuration) {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("constant", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config -> {
                                    throw new AssertionError("pure compilation invoked factory");
                                });
        return ActorAgentGraph.builder()
                .node("result", List.of(), tasks.bind(descriptor.reference(), configuration))
                .build();
    }

    @Test
    void fullConfigurationParticipatesInPlanIdentityWithoutExposingBusinessData() {
        var first = graph(Values.of("private", "NOT_EXPORTED_123"));
        var same = graph(Values.of("private", "NOT_EXPORTED_123"));
        var different = graph(Values.of("private", "changed"));
        assertEquals(first.plan(), same.plan());
        assertEquals(first.plan().hashCode(), same.plan().hashCode());
        assertNotEquals(first.plan(), different.plan());
        assertTrue(first.plan().sameStructure(different.plan()));
        assertEquals(
                first.plan().definitionHash("handlers-1"),
                same.plan().definitionHash("handlers-1"));
        assertNotEquals(
                first.plan().definitionHash("handlers-1"),
                different.plan().definitionHash("handlers-1"));
        assertFalse(first.plan().toJson().contains("NOT_EXPORTED_123"));
        assertTrue(
                first.plan()
                        .nodes()
                        .get("result")
                        .taskBindings()
                        .get(0)
                        .configurationHash()
                        .matches("[0-9a-f]{64}"));
    }

    @Test
    void numericJavaTypesNegativeZeroScaleCollectionShapeAndConfigurationOrderAreKept() {
        var hashes = new java.util.HashSet<String>();
        for (Object value :
                List.of(
                        (byte) 1,
                        (short) 1,
                        1,
                        1L,
                        1f,
                        1d,
                        new java.math.BigInteger("1"),
                        new java.math.BigDecimal("1"),
                        new java.math.BigDecimal("1.0"),
                        0d,
                        -0d,
                        List.of("one"),
                        Map.of("one", "one")))
            assertTrue(
                    hashes.add(graph(Values.of("v", value)).plan().definitionHash("h")),
                    value.getClass().getName());
        var one = new LinkedHashMap<String, Object>();
        one.put("a", 1);
        one.put("b", 2);
        var two = new LinkedHashMap<String, Object>();
        two.put("b", 2);
        two.put("a", 1);
        assertNotEquals(
                graph(Values.copyOf(one)).plan().definitionHash("h"),
                graph(Values.copyOf(two)).plan().definitionHash("h"));
    }

    @Test
    void
            publishedReferenceIncludesDeclaredImplementationVersionAndCanBeRepublishedWithoutHashRecursion() {
        var original = graph(Values.of("v", 21));
        var first = PublishedGraph.prepare("sum", "1", "build-a", original);
        var second = PublishedGraph.prepare("sum", "2", "build-a", first.graph());
        assertEquals(first.reference().definitionHash(), second.reference().definitionHash());
        assertNotEquals(first.reference(), second.reference());
        assertNotEquals(first.graph().plan(), second.graph().plan());
        assertTrue(first.graph().plan().sameStructure(second.graph().plan()));
        assertTrue(original.graphReference().isEmpty());
        assertEquals(first.reference(), first.graph().graphReference().orElseThrow());
        assertEquals(first.reference(), first.graph().plan().graphReference().orElseThrow());
        assertNotEquals(
                first.reference().definitionHash(),
                PublishedGraph.prepare("sum", "3", "build-b", original)
                        .reference()
                        .definitionHash());
        assertEquals(
                original.plan().definitionHash("build-a"),
                first.graph().plan().definitionHash("build-a"));
    }

    @Test
    void topologyTaskVersionSchemaAndMappingsAllAffectDeclaredDefinitionHash() {
        var registry = new TaskRegistry();
        for (String version : List.of("1", "2"))
            registry.registerVersion(
                    TaskDescriptor.inMemory("value", version), config -> context -> {});
        var task = registry.bind(new merak.graph.TaskReference("value", "1"), Values.empty());
        var hashes = new java.util.HashSet<String>();
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node("a", List.of(), task)
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node(
                                        "a",
                                        List.of(),
                                        registry.bind(
                                                new merak.graph.TaskReference("value", "2"),
                                                Values.empty()))
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node("b", List.of(), task)
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node("a", List.of(), task)
                                .projectOutput()
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node("a", List.of(), task)
                                .inputSchema(ConfigurationSchema.anyObject())
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .boundNode(
                                        "a",
                                        List.of(),
                                        NodeBindings.builder()
                                                .input(
                                                        "x",
                                                        ValueBinding.optional(
                                                                ValueReference.parameter("x")))
                                                .build(),
                                        task)
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .boundNode(
                                        "a",
                                        List.of(),
                                        NodeBindings.builder()
                                                .outputSchema(ConfigurationSchema.anyObject())
                                                .build(),
                                        task)
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node("a", List.of(), task)
                                .node("b", List.of(), task)
                                .build()
                                .plan()
                                .definitionHash("h")));
        assertTrue(
                hashes.add(
                        ActorAgentGraph.builder()
                                .node("a", List.of(), task)
                                .node("b", List.of("a"), task)
                                .build()
                                .plan()
                                .definitionHash("h")));
    }

    @Test
    void anonymousAndUnversionedFactoriesHaveNoInventedPublicationIdentityAndAreNeverInspected() {
        var calls = new AtomicInteger();
        var raw =
                ActorAgentGraph.builder()
                        .node(
                                "a",
                                List.of(),
                                () -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                })
                        .build();
        var parser =
                new JsonGraphParser(
                        new TaskRegistry()
                                .registerVersion(
                                        TaskDescriptor.inMemory("named", "1"),
                                        config -> {
                                            calls.incrementAndGet();
                                            return context -> {};
                                        }));
        assertThrows(
                GraphDefinitionException.class,
                () ->
                        parser.parse(
                                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"a\",\"tasks\":[{\"type\":\"named\"}]}]}"));
        var versioned =
                parser.parse(
                        "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"a\",\"tasks\":[{\"type\":\"named\",\"version\":\"1\"}]}]}");
        assertThrows(
                IllegalArgumentException.class, () -> PublishedGraph.prepare("g", "1", "h", raw));
        assertDoesNotThrow(() -> PublishedGraph.prepare("g", "1", "h", versioned));
        assertEquals(0, calls.get());
        var old =
                new GraphPlan.TaskPlan(
                        GraphPlan.BindingKind.UNVERSIONED,
                        "a",
                        "",
                        "",
                        TaskDescriptor.Effect.UNKNOWN,
                        TaskDescriptor.Recovery.NONE,
                        "",
                        merak.graph.TaskDescriptor.StopContract.NONE);
        assertEquals("", old.configurationHash());
    }

    @Test
    void referencesValidateEveryFieldAndHashFormat() {
        for (String name : new String[] {null, "", " ", "x".repeat(257)}) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new GraphReference(name, "1", 1, "a".repeat(64), "h"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new GraphReference("g", name, 1, "a".repeat(64), "h"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new GraphReference("g", "1", 1, "a".repeat(64), name));
        }
        for (String hash : new String[] {null, "", "a".repeat(63), "A".repeat(64), "g".repeat(64)})
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new GraphReference("g", "1", 1, hash, "h"));
        assertThrows(
                IllegalArgumentException.class,
                () -> new GraphReference("g", "1", 0, "a".repeat(64), "h"));
    }
}
