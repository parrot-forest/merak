package merak.graph;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class VersionedTaskRegistryTest {
    private static TaskDescriptor descriptor(String version) {
        return new TaskDescriptor(
                new TaskReference("constant", version),
                ConfigurationSchema.of(
                        """
                {"type":"object","properties":{"value":{"type":"integer"}},"required":["value"],"additionalProperties":false}
                """),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    @Test
    void exactVersionsCoexistAndLegacyResolutionDoesNotChooseAnImplicitVersion() throws Exception {
        var calls = new AtomicInteger();
        var registry = new TaskRegistry();
        registry.registerVersion(
                descriptor("1"),
                config -> {
                    calls.incrementAndGet();
                    return context ->
                            context.setResult("value", config.require("value", Integer.class));
                });
        registry.registerVersion(
                descriptor("2"),
                config -> {
                    calls.incrementAndGet();
                    return context ->
                            context.setResult("value", config.require("value", Integer.class) * 2);
                });
        assertThrows(
                NoSuchMethodException.class,
                () -> TaskRegistry.class.getMethod("resolve", String.class, Values.class));
        assertThrows(
                NoSuchMethodException.class,
                () ->
                        TaskRegistry.class.getMethod(
                                "register", String.class, java.util.function.Function.class));
        assertEquals(
                TaskRegistry.ResolutionFailure.UNKNOWN_VERSION,
                assertThrows(
                                TaskRegistry.ResolutionException.class,
                                () ->
                                        registry.bind(
                                                new merak.graph.TaskReference("constant", "3"),
                                                Values.empty()))
                        .reason());
        assertEquals(
                TaskRegistry.ResolutionFailure.UNKNOWN_TYPE,
                assertThrows(
                                TaskRegistry.ResolutionException.class,
                                () ->
                                        registry.bind(
                                                new merak.graph.TaskReference("missing", "1"),
                                                Values.empty()))
                        .reason());
        assertEquals(0, calls.get());
        try (var engine = MerakEngine.createAndStart()) {
            for (String version : List.of("1", "2")) {
                var binding =
                        registry.bind(
                                new TaskReference("constant", version), Values.of("value", 21));
                assertEquals(version, binding.descriptor().reference().version());
                assertEquals("constant", binding.type());
                var graph = ActorAgentGraph.builder().node("result", List.of(), binding).build();
                var result = engine.submit(MerakJob.of("version" + version, graph)).await();
                assertTrue(result.isSucceed());
                assertEquals(
                        version.equals("1") ? 21 : 42,
                        result.result().get("value", Integer.class).get());
            }
        }
        assertEquals(2, calls.get());
        assertEquals(2, registry.descriptors().size());
        assertThrows(UnsupportedOperationException.class, () -> registry.descriptors().clear());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        registry.registerVersion(
                                TaskDescriptor.inMemory("constant", "1"), config -> context -> {}));
        assertEquals(
                "1",
                registry.bind(new TaskReference("constant", "1"), Values.of("value", 21))
                        .descriptor()
                        .reference()
                        .version());
    }

    @Test
    void invalidConfigurationFailsBeforeFactoryCreationAndPlanStoresOnlyDeclaredMetadata()
            throws Exception {
        var calls = new AtomicInteger();
        var contract = descriptor("1");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                contract,
                                config -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                });
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        registry.bind(
                                new merak.graph.TaskReference("constant", "1"),
                                Values.of("value", "SECRET")));
        var binding = registry.bind(contract.reference(), Values.of("value", 123456789));
        assertEquals(123456789, binding.configuration().require("value", Integer.class));
        var graph = ActorAgentGraph.builder().node("result", List.of(), binding).build();
        var metadata = graph.plan().nodes().get("result").taskBindings().get(0);
        assertEquals(GraphPlan.BindingKind.VERSIONED, metadata.binding());
        assertEquals("constant", metadata.type());
        assertEquals("1", metadata.version());
        assertEquals(contract.configurationSchema().sha256(), metadata.configurationSchemaHash());
        assertEquals(TaskDescriptor.Effect.PURE, metadata.effect());
        assertEquals(TaskDescriptor.Recovery.REPLAY_SAFE, metadata.recovery());
        assertFalse(graph.plan().toJson().contains("123456789"));
        assertFalse(binding.toString().contains("123456789"));
        assertEquals(0, calls.get());
        assertThrows(
                UnsupportedOperationException.class,
                () -> graph.plan().nodes().get("result").taskBindings().clear());
        var raw = ActorAgentGraph.builder().node("result", List.of(), () -> context -> {}).build();
        assertTrue(graph.plan().sameStructure(raw.plan()));
        assertNotEquals(graph.plan(), raw.plan());
        assertFalse(graph.plan().sameStructure(null));
        assertFalse(
                graph.plan()
                        .sameStructure(
                                ActorAgentGraph.builder()
                                        .node("different", List.of(), () -> context -> {})
                                        .build()
                                        .plan()));
    }

    @Test
    void snapshotAndAlreadyResolvedBindingsAreUnaffectedByLaterRegistrationsOrOtherRegistries() {
        var first = new TaskRegistry().registerVersion(descriptor("1"), config -> context -> {});
        var snapshot = first.snapshot();
        var binding = snapshot.bind(new TaskReference("constant", "1"), Values.of("value", 7));
        first.registerVersion(descriptor("2"), config -> context -> {});
        assertEquals(1, snapshot.descriptors().size());
        assertEquals(2, first.descriptors().size());
        assertEquals("1", binding.descriptor().reference().version());
        assertThrows(
                TaskRegistry.ResolutionException.class,
                () ->
                        snapshot.bind(
                                new merak.graph.TaskReference("constant", "2"),
                                Values.of("value", 7)));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        snapshot.registerVersion(
                                merak.graph.TaskDescriptor.inMemory("legacy", "1"),
                                config -> context -> {}));
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.registerVersion(descriptor("3"), config -> context -> {}));
        assertThrows(
                TaskRegistry.ResolutionException.class,
                () ->
                        new TaskRegistry()
                                .bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 7)));
    }

    @Test
    void jsonResolvesExactVersionsAndReportsMissingVersionOrInvalidConfigAtTheirLocations()
            throws Exception {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("1"),
                                config ->
                                        context ->
                                                context.setResult(
                                                        "value",
                                                        config.require("value", Integer.class)));
        var parser = new JsonGraphParser(registry);
        String json =
                "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"result\",\"tasks\":[{\"type\":\"constant\",\"version\":\"1\",\"config\":{\"value\":42}}]}]}";
        var graph = parser.parse(json);
        var code =
                ActorAgentGraph.builder()
                        .node(
                                "result",
                                List.of(),
                                registry.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 42)))
                        .build();
        assertEquals(code.plan(), graph.plan());
        assertEquals(code.plan().toJson(), graph.plan().toJson());
        assertEquals(
                "/nodes/0/tasks/0/version:",
                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse(json.replace("\"version\":\"1\",", "")))
                        .getMessage()
                        .split(" ")[0]);
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        parser.parse(
                                                json.replace(
                                                        "\"version\":\"1\"", "\"version\":\"2\"")))
                        .getMessage()
                        .startsWith("/nodes/0/tasks/0/version:"));
        assertTrue(
                assertThrows(
                                IllegalArgumentException.class,
                                () -> parser.parse(json.replace("constant", "absent")))
                        .getMessage()
                        .startsWith("/nodes/0/tasks/0/type:"));
        var invalid =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> parser.parse(json.replace("42", "\"PRIVATE_VALUE\"")));
        assertTrue(invalid.getMessage().startsWith("/nodes/0/tasks/0/config:"));
        assertFalse(invalid.toString().contains("PRIVATE_VALUE"));
        assertNull(invalid.getCause());
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("versioned_json", graph));
            assertEquals(42, handle.await().result().get("value", Integer.class).get());
            assertSame(graph.plan(), handle.plan().orElseThrow());
        }
    }

    @Test
    void concurrentDuplicateRegistrationHasExactlyOneWinnerAndDoesNotInvokeFactories()
            throws Exception {
        var registry = new TaskRegistry();
        var descriptor = descriptor("1");
        var calls = new AtomicInteger();
        var executor = Executors.newFixedThreadPool(4);
        try {
            var tasks = new java.util.ArrayList<Callable<Boolean>>();
            for (int i = 0; i < 40; i++)
                tasks.add(
                        () -> {
                            try {
                                registry.registerVersion(
                                        descriptor,
                                        config -> {
                                            calls.incrementAndGet();
                                            return context -> {};
                                        });
                                return true;
                            } catch (IllegalArgumentException duplicate) {
                                return false;
                            }
                        });
            int successes = 0;
            for (var result : executor.invokeAll(tasks)) if (result.get()) successes++;
            assertEquals(1, successes);
            assertEquals(1, registry.descriptors().size());
            assertEquals(0, calls.get());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    void invalidContractsNamesDuplicateDefinitionsAndNullFactoriesAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> new TaskReference(" ", "1"));
        assertThrows(IllegalArgumentException.class, () -> new TaskReference("name", ""));
        assertThrows(
                IllegalArgumentException.class, () -> new TaskReference("name", "x".repeat(257)));
        assertThrows(IllegalArgumentException.class, () -> new TaskReference(null, "1"));
        var base = TaskDescriptor.inMemory("plain", "1");
        assertEquals(TaskDescriptor.Recovery.NONE, base.recovery());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskDescriptor(
                                base.reference(),
                                base.configurationSchema(),
                                TaskDescriptor.Effect.UNKNOWN,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new TaskDescriptor(
                                base.reference(),
                                base.configurationSchema(),
                                TaskDescriptor.Effect.WRITE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE));
        new TaskDescriptor(
                base.reference(),
                base.configurationSchema(),
                TaskDescriptor.Effect.WRITE,
                TaskDescriptor.Recovery.IDEMPOTENT,
                merak.graph.TaskDescriptor.StopContract.NONE);
        new TaskDescriptor(
                base.reference(),
                base.configurationSchema(),
                TaskDescriptor.Effect.WRITE,
                TaskDescriptor.Recovery.RECONCILE,
                merak.graph.TaskDescriptor.StopContract.NONE);
        var registry = new TaskRegistry().registerVersion(base, config -> null);
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.registerVersion(base, config -> context -> {}));
        assertThrows(
                NullPointerException.class,
                () -> registry.registerVersion(null, config -> context -> {}));
        assertThrows(
                NullPointerException.class,
                () -> registry.registerVersion(TaskDescriptor.inMemory("other", "1"), null));
        assertThrows(
                NullPointerException.class,
                () ->
                        registry.bind(new merak.graph.TaskReference("plain", "1"), Values.empty())
                                .get());
        assertThrows(NullPointerException.class, () -> registry.bind(null, Values.empty()));
    }

    @Test
    void equalNamesAndVersionsInTwoRegistriesRemainIsolatedAcrossTwoEngines() throws Exception {
        var first =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("1"),
                                config -> context -> context.setResult("value", 1));
        var second =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("1"),
                                config -> context -> context.setResult("value", 2));
        try (var left = MerakEngine.createAndStart();
                var right = MerakEngine.createAndStart()) {
            var leftGraph =
                    ActorAgentGraph.builder()
                            .node(
                                    "result",
                                    List.of(),
                                    first.bind(
                                            new merak.graph.TaskReference("constant", "1"),
                                            Values.of("value", 7)))
                            .build();
            var rightGraph =
                    ActorAgentGraph.builder()
                            .node(
                                    "result",
                                    List.of(),
                                    second.bind(
                                            new merak.graph.TaskReference("constant", "1"),
                                            Values.of("value", 7)))
                            .build();
            var one = left.submit(MerakJob.of("isolated", leftGraph));
            var two = right.submit(MerakJob.of("isolated", rightGraph));
            assertEquals(1, one.await().result().get("value", Integer.class).get());
            assertEquals(2, two.await().result().get("value", Integer.class).get());
            assertEquals(one.plan(), two.plan(), "合同相同不证明两个宿主工厂行为相同");
        }
    }

    @Test
    void factoryInitializationFailureBelongsToTheRunAndIsNeverPreflighted() throws Exception {
        var calls = new AtomicInteger();
        var failure = new AssertionError("factory failed");
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("1"),
                                config -> {
                                    calls.incrementAndGet();
                                    throw failure;
                                });
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "result",
                                List.of(),
                                registry.bind(
                                        new merak.graph.TaskReference("constant", "1"),
                                        Values.of("value", 7)))
                        .build();
        assertEquals(0, calls.get());
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("initialization", graph));
            var result = handle.await();
            assertTrue(result.isFailed());
            assertSame(failure, result.cause());
            assertEquals(1, calls.get());
            assertEquals(
                    "1",
                    handle.plan()
                            .orElseThrow()
                            .nodes()
                            .get("result")
                            .taskBindings()
                            .get(0)
                            .version());
            assertEquals(merak.api.NodeState.FAILED, handle.nodeSnapshots().get("result").state());
        }
    }

    @Test
    void concurrentBindingsShareTheImmutableCompiledSchemaWithoutCallingFactories()
            throws Exception {
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor("1"),
                                config -> {
                                    calls.incrementAndGet();
                                    return context -> {};
                                });
        String schema = registry.descriptors().get(0).configurationSchema().json();
        var executor = Executors.newFixedThreadPool(4);
        try {
            var tasks = new java.util.ArrayList<Callable<Boolean>>();
            for (int i = 0; i < 200; i++) {
                int value = i;
                tasks.add(
                        () ->
                                registry.bind(
                                                        new TaskReference("constant", "1"),
                                                        Values.of("value", value))
                                                .configuration()
                                                .require("value", Integer.class)
                                        == value);
            }
            for (var result : executor.invokeAll(tasks)) assertTrue(result.get());
            assertEquals(0, calls.get());
            assertEquals(schema, registry.descriptors().get(0).configurationSchema().json());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS));
        }
    }

    @Test
    void codeBindingsFreezeNestedConfigurationBeforeAnyRunOrFactoryInitialization()
            throws Exception {
        var items = new java.util.ArrayList<>(List.of("original"));
        var nested = new java.util.LinkedHashMap<String, Object>();
        nested.put("items", items);
        var contract = TaskDescriptor.inMemory("snapshot", "1");
        var calls = new AtomicInteger();
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                contract,
                                configuration -> {
                                    calls.incrementAndGet();
                                    return context -> {
                                        Map<?, ?> saved =
                                                configuration.require("nested", Map.class);
                                        var values = (List<?>) saved.get("items");
                                        assertThrows(
                                                UnsupportedOperationException.class, saved::clear);
                                        assertThrows(
                                                UnsupportedOperationException.class, values::clear);
                                        context.setResult("value", values.get(0));
                                    };
                                });
        var binding = registry.bind(contract.reference(), Values.of("nested", nested));
        items.set(0, "changed");
        nested.clear();
        var graph = ActorAgentGraph.builder().node("result", List.of(), binding).build();
        assertEquals(0, calls.get());
        try (var engine = MerakEngine.createAndStart()) {
            for (int i = 0; i < 2; i++)
                assertEquals(
                        "original",
                        engine.submit(MerakJob.of("snapshot", graph))
                                .await()
                                .result()
                                .get("value", String.class)
                                .get());
            assertEquals(2, calls.get());
        }
    }
}
