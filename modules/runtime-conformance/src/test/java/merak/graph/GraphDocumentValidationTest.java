package merak.graph;

import merak.api.Task;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class GraphDocumentValidationTest {
    private static TaskRegistry registry() {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                new TaskReference("unit", "1"),
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        ignored -> {
                            throw new AssertionError("Compilation invoked a business factory");
                        });
    }

    private static Values graph(Map<String, Object> config) {
        var task = new LinkedHashMap<String, Object>();
        task.put("type", "unit");
        task.put("version", "1");
        task.put("config", config);
        return Values.copyOf(
                new LinkedHashMap<>(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(Map.of("id", "unit", "tasks", List.of(task))))));
    }

    @Test
    void valuesAreDeeplyFrozenAndToStringDoesNotRevealConfiguration() {
        var list = new ArrayList<>(List.of("private-value"));
        var config = new LinkedHashMap<String, Object>();
        config.put("items", list);
        var document = GraphDocument.of(graph(config));
        var hash = document.contentHash();
        list.add("changed");
        config.put("later", true);
        var binding =
                (TaskBinding) document.compile(registry()).nodes().get("unit").pipeline().get(0);
        assertEquals(
                List.of("private-value"), binding.configuration().require("items", List.class));
        assertFalse(binding.configuration().get("later").isPresent());
        assertEquals(hash, document.contentHash());
        assertFalse(document.toString().contains("private-value"));
        assertThrows(UnsupportedOperationException.class, () -> document.graph().asMap().clear());
        assertThrows(
                UnsupportedOperationException.class,
                () -> binding.configuration().require("items", List.class).clear());
        assertEquals(document, GraphDocument.fromValues(document.toValues()));
        assertEquals(document.hashCode(), GraphDocument.fromValues(document.toValues()).hashCode());
        assertNotEquals(document, new Object());
        assertTrue(document.documentBytes() > 0);
    }

    @Test
    void allSupportedConfigurationNumberTypesSurviveTheDataEnvelopeAndCompiler() {
        var numbers = new LinkedHashMap<String, Object>();
        numbers.put("byte", (byte) 2);
        numbers.put("short", (short) 2);
        numbers.put("integer", 2);
        numbers.put("long", 2L);
        numbers.put("bigInteger", BigInteger.valueOf(2));
        numbers.put("decimal", new BigDecimal("2.000"));
        numbers.put("float", -0.0f);
        numbers.put("double", -0.0d);
        var document = GraphDocument.of(graph(numbers));
        var restored = GraphDocument.fromValues(document.toValues());
        var bound =
                (TaskBinding) restored.compile(registry()).nodes().get("unit").pipeline().get(0);
        for (var entry : numbers.entrySet()) {
            var value = bound.configuration().get(entry.getKey()).orElseThrow();
            assertEquals(entry.getValue().getClass(), value.getClass());
            assertEquals(entry.getValue(), value);
        }
        assertNotEquals(
                document.contentHash(), GraphDocument.of(graph(Map.of("long", 2))).contentHash());
        assertNotEquals(
                GraphDocument.of(graph(Map.of("n", 2))).contentHash(),
                GraphDocument.of(graph(Map.of("n", 2L))).contentHash());
        var forward = new LinkedHashMap<String, Object>();
        forward.put("a", 1);
        forward.put("b", 2);
        var backward = new LinkedHashMap<String, Object>();
        backward.put("b", 2);
        backward.put("a", 1);
        assertNotEquals(
                GraphDocument.of(graph(forward)),
                GraphDocument.of(graph(backward)),
                "Declared configuration order is retained");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "{}",
                "null",
                "[]",
                "{\"documentVersion\":2,\"graph\":{}}",
                "{\"documentVersion\":1.0,\"graph\":{}}",
                "{\"documentVersion\":1,\"graph\":{},\"extra\":true}",
                "{\"documentVersion\":1,\"graph\":{\"schemaVersion\":1}} {}",
                "{\"documentVersion\":1,\"documentVersion\":1,\"graph\":{}}",
                "{\"documentVersion\":1,\"graph\":{\"schemaVersion\":2}}",
                "{\"documentVersion\":1,\"graph\":{\"schemaVersion\":1,\"nodes\":[],\"x\":1e400}}"
            })
    void malformedEnvelopesAreRejected(String input) {
        assertThrows(IllegalArgumentException.class, () -> GraphDocument.parse(input));
    }

    @Test
    void strictEnvelopeCanCompileExactlyRegisteredTasks() {
        var document =
                GraphDocument.parse(
                        "{\"documentVersion\":1,\"graph\":{\"schemaVersion\":1,\"nodes\":[{\"id\":\"unit\",\"tasks\":[{\"type\":\"unit\",\"version\":\"1\",\"config\":{\"negativeZero\":-0.0}}]}]}}");
        var binding =
                (TaskBinding) document.compile(registry()).nodes().get("unit").pipeline().get(0);
        assertEquals(
                Double.doubleToRawLongBits(-0.0),
                Double.doubleToRawLongBits(
                        binding.configuration().require("negativeZero", Double.class)));
    }

    @Test
    void versionlessFactoriesAndUnknownVersionsAreRejectedWithoutFactoryInvocation() {
        var tasks =
                registry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("legacy", "1"),
                                ignored -> {
                                    throw new AssertionError("Factory invoked");
                                });
        var old =
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "old",
                                                "tasks",
                                                List.of(Map.of("type", "legacy"))))));
        assertThrows(IllegalArgumentException.class, () -> GraphDocument.of(old).compile(tasks));
        var unknown =
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "x",
                                                "tasks",
                                                List.of(Map.of("type", "unit", "version", "2"))))));
        assertThrows(
                IllegalArgumentException.class, () -> GraphDocument.of(unknown).compile(tasks));
    }

    @Test
    void unknownFieldsCyclesAndSchemaMismatchesUseTheOriginalGraphCompiler() {
        var extra = new LinkedHashMap<>(graph(Map.of()).asMap());
        extra.put("arbitraryCode", "private-body");
        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> GraphDocument.of(Values.copyOf(extra)).compile(registry()));
        assertFalse(failure.toString().contains("private-body"));
        var node =
                Map.of(
                        "id",
                        "unit",
                        "dependsOn",
                        List.of("unit"),
                        "tasks",
                        List.of(Map.of("type", "unit", "version", "1")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphDocument.of(
                                        Values.copyOf(
                                                Map.of("schemaVersion", 1, "nodes", List.of(node))))
                                .compile(registry()));
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("unit", "1"),
                                        ConfigurationSchema.of(
                                                "{\"type\":\"object\",\"required\":[\"required\"]}"),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    throw new AssertionError();
                                });
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphDocument.of(graph(Map.of())).compile(tasks));
    }

    @Test
    void hostileObjectsNullAndIndependentDefaultSlotsNeverReachObjectSerialization() {
        var hostile =
                new Object() {
                    @Override
                    public String toString() {
                        throw new AssertionError();
                    }

                    public String getValue() {
                        throw new AssertionError();
                    }
                };
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphDocument.of(graph(Map.of("hostile", hostile))));
        var value = new merak.core.base.ValueMap();
        value.setObject("named", true);
        value.setObject("default");
        assertThrows(IllegalArgumentException.class, () -> GraphDocument.of(Values.from(value)));
        assertThrows(NullPointerException.class, () -> GraphDocument.of(null));
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphDocument.of(Values.of("nodes", List.of())));
    }

    @Test
    void documentBytesTokenDepthPropertyAndStructuralLimitsApplyToDataCompilation() {
        var document = GraphDocument.of(graph(Map.of("text", "value")));
        var defaults = JsonGraphParser.Limits.defaults();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        document.compile(
                                registry(),
                                defaults.toBuilder()
                                        .maxDocumentBytes(document.documentBytes() - 1)
                                        .build(),
                                null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        document.compile(
                                registry(), defaults.toBuilder().maxStringLength(3).build(), null));
        assertThrows(
                IllegalArgumentException.class,
                () -> document.compile(registry(), defaults.toBuilder().maxDepth(2).build(), null));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphDocument.of(graph(Map.of("number", 12345)))
                                .compile(
                                        registry(),
                                        defaults.toBuilder().maxNumberLength(4).build(),
                                        null));
        assertThrows(
                IllegalArgumentException.class,
                () -> GraphDocument.of(graph(Map.of("many", Collections.nCopies(100_001, 1)))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        GraphDocument.of(
                                graph(
                                        Map.of(
                                                "wide",
                                                Collections.nCopies(40, "x".repeat(30_000))))));
    }
}
