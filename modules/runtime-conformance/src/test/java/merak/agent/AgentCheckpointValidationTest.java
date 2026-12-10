package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class AgentCheckpointValidationTest {
    private static TaskBinding validator;
    private static TaskCheckpointView valid;
    private static AtomicInteger sdkCalls;

    @BeforeAll
    static void actualAgentFrame() throws Exception {
        sdkCalls = new AtomicInteger();
        var last = new AtomicReference<Map.Entry<String, Values>>();
        var descriptor =
                new ToolDescriptor(
                        new TaskReference("lookup", "1"),
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(5),
                        "lookup",
                        1,
                        1,
                        Set.of(),
                        false,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var tools =
                new ToolRegistry()
                        .register(
                                descriptor,
                                (call, context) -> {
                                    sdkCalls.incrementAndGet();
                                    return CompletableFuture.completedStage(
                                            Values.of("answer", 42));
                                });
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) -> {
                            sdkCalls.incrementAndGet();
                            last.set(
                                    Map.entry(
                                            context.attempt().node().path(),
                                            Values.copyOf(
                                                    Map.of(
                                                            "formatVersion",
                                                            2,
                                                            "goal",
                                                            request.goal(),
                                                            "dropped",
                                                            0L,
                                                            "messages",
                                                            request.context().stream()
                                                                    .map(
                                                                            message ->
                                                                                    Map.of(
                                                                                            "source",
                                                                                            message.source()
                                                                                                    .name(),
                                                                                            "content",
                                                                                            message.content()
                                                                                                    .asMap()))
                                                                    .toList()))));
                            AgentAction action =
                                    context.attempt().node().iteration() == 1
                                            ? new AgentAction.CallTools(
                                                    List.of(
                                                            new ToolCall(
                                                                    "one",
                                                                    descriptor.reference(),
                                                                    Values.empty())))
                                            : new AgentAction.AwaitEvent(
                                                    "continue", List.of(), Duration.ofSeconds(15));
                            return CompletableFuture.completedStage(
                                    new ModelResponse(action, new ModelResponse.Usage(1, 1, 0)));
                        },
                        Values.empty(),
                        "rules",
                        tools,
                        Set.of(descriptor.reference()),
                        Set.of(),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var job = AgentJobs.job("validation", definition, AgentInput.goal("goal"));
        validator = (TaskBinding) job.graph().nodes().get("agent.loop").pipeline().get(0);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(job);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(6),
                    () -> {
                        while (handle.waitSnapshots().isEmpty()) Thread.sleep(1);
                    });
            valid =
                    new TaskCheckpointView(
                            handle.id(),
                            0,
                            true,
                            job.parameters(),
                            handle.taskStateSnapshots(),
                            handle.nodeSnapshots(),
                            Map.of(
                                    "/",
                                    job.parameters(),
                                    last.get().getKey(),
                                    last.get().getValue()),
                            java.util.Map.of());
            validator.validateCheckpoint(valid);
            assertTrue(handle.cancel());
            handle.await();
        }
    }

    @Test
    void actualAgentBudgetBatchAttemptAndResponsesAreValidatedWithoutSdkOrFactoryInvocation() {
        int before = sdkCalls.get();
        validator.validateCheckpoint(valid);
        assertEquals(before, sdkCalls.get());
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 4, 5, 6})
    void previousSessionFormatsAreRejectedBeforeSdkInvocation(int version) {
        var saved = valid.taskStates().get(AgentSessionAccess.KEY);
        var document = new LinkedHashMap<>(saved.data().asMap());
        document.put("formatVersion", version);
        var states = new LinkedHashMap<>(valid.taskStates());
        states.put(
                AgentSessionAccess.KEY,
                new TaskStateSnapshot(saved.revision(), Values.copyOf(document)));
        var candidate =
                new TaskCheckpointView(
                        valid.runId(),
                        valid.ownerEpoch(),
                        true,
                        valid.parameters(),
                        states,
                        valid.nodes(),
                        valid.scopeParameters(),
                        java.util.Map.of());
        int before = sdkCalls.get();
        assertThrows(RuntimeException.class, () -> validator.validateCheckpoint(candidate));
        assertEquals(before, sdkCalls.get());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.EnumSource(GraphEvolutionMode.class)
    void actualGeneratedPlanScopesAreNotDecodedAsAgentWindowsOrToolCalls(GraphEvolutionMode mode)
            throws Exception {
        var calls = new AtomicInteger();
        var generated = new AtomicInteger();
        var round = new AtomicReference<String>();
        var child = new AtomicReference<Map.Entry<String, Values>>();
        var reference = new TaskReference("checkpoint.plan", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored ->
                                        context -> {
                                            generated.incrementAndGet();
                                            child.set(
                                                    Map.entry(
                                                            context.attemptIdentity()
                                                                    .orElseThrow()
                                                                    .node()
                                                                    .path(),
                                                            context.parameters()));
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "continue",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(15),
                                                            1024));
                                        });
        var policy =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(reference)
                        .modes(Set.of(mode))
                        .build();
        var node =
                Values.copyOf(
                        Map.of(
                                "id",
                                "fresh",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("execute")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                reference.type(),
                                                "version",
                                                reference.version()))));
        var plan =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "validation", 0, GraphPatch.builder().addNode(node).build())
                        : new GraphEvolutionRequest(
                                "validation",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(node.asMap())))),
                                Values.of("messages", "application-data"),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        var definition =
                new AgentDefinition(
                                new TaskReference("model", "1"),
                                (request, context) -> {
                                    calls.incrementAndGet();
                                    round.set(context.attempt().node().path());
                                    return CompletableFuture.completedStage(
                                            new ModelResponse(
                                                    new AgentAction.EvolveGraph(plan),
                                                    new ModelResponse.Usage(1, 1, 0)));
                                },
                                Values.empty(),
                                "rules",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of(),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy));
        var input = AgentInput.goal("plan");
        var job = AgentJobs.job("checkpoint.plan", definition, input);
        var binding = (TaskBinding) job.graph().nodes().get("agent.loop").pipeline().get(0);
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(job);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(6),
                    () -> {
                        while (handle.waitSnapshots().isEmpty()) Thread.sleep(1);
                    });
            try {
                var scopes = new LinkedHashMap<String, Values>();
                scopes.put("/", job.parameters());
                scopes.put(round.get(), AgentWindow.initial(definition, input).toValues());
                handle.nodeSnapshots().values().stream()
                        .filter(snapshot -> snapshot.identity().nodeId().equals("execute"))
                        .forEach(
                                snapshot ->
                                        scopes.put(
                                                snapshot.identity().path(),
                                                Values.of(
                                                        "action",
                                                        AgentActionCodec.toValues(
                                                                        new AgentAction.EvolveGraph(
                                                                                plan))
                                                                .asMap())));
                scopes.put(child.get().getKey(), child.get().getValue());
                var view =
                        new TaskCheckpointView(
                                handle.id(),
                                0,
                                true,
                                job.parameters(),
                                handle.taskStateSnapshots(),
                                handle.nodeSnapshots(),
                                scopes,
                                java.util.Map.of());
                binding.validateCheckpoint(view);
                assertEquals(1, calls.get());
                assertEquals(1, generated.get());
                var corrupted = new LinkedHashMap<>(scopes);
                corrupted.put(round.get(), Values.of("messages", "broken"));
                assertThrows(
                        RuntimeException.class,
                        () ->
                                binding.validateCheckpoint(
                                        new TaskCheckpointView(
                                                view.runId(),
                                                0,
                                                true,
                                                view.parameters(),
                                                view.taskStates(),
                                                view.nodes(),
                                                corrupted,
                                                java.util.Map.of())));
                assertEquals(1, calls.get());
                assertEquals(1, generated.get());
            } finally {
                assertTrue(handle.cancel());
                handle.await();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "inputRole",
                "windowGoal",
                "windowSystem",
                "requestHash",
                "missingSession",
                "legacy",
                "missingIntent",
                "attemptId",
                "futureEpoch",
                "missingBatchParent",
                "unsupportedFeedback",
                "unsupportedModelTurn",
                "response"
            })
    void corruptBusinessAssociationsAreRejectedAsPureData(String mode) {
        var states = new LinkedHashMap<>(valid.taskStates());
        var nodes = new LinkedHashMap<>(valid.nodes());
        var scopes = new LinkedHashMap<>(valid.scopeParameters());
        var parameters = valid.parameters();
        var saved = states.get(AgentSessionAccess.KEY);
        var session = new LinkedHashMap<>(saved.data().asMap());
        var operations = new ArrayList<>((List<Object>) session.get("operations"));
        var model = new LinkedHashMap<>((Map<String, Object>) operations.get(0));
        String key = (String) model.get("key");
        var intents = new LinkedHashMap<>((Map<String, Object>) session.get("intents"));
        var intent = new LinkedHashMap<>((Map<String, Object>) intents.get(key));
        switch (mode) {
            case "inputRole" ->
                    parameters =
                            Values.of(
                                    "agentInput",
                                    Map.of(
                                            "formatVersion",
                                            1,
                                            "goal",
                                            "goal",
                                            "context",
                                            List.of(
                                                    Map.of(
                                                            "source", "SYSTEM", "content",
                                                            Map.of()))));
            case "windowGoal", "windowSystem", "requestHash" -> {
                String path =
                        scopes.keySet().stream()
                                .filter(value -> !value.equals("/"))
                                .findFirst()
                                .orElseThrow();
                var carry = new LinkedHashMap<>(scopes.get(path).asMap());
                if (mode.equals("windowGoal")) carry.put("goal", "changed");
                else {
                    var messages = new ArrayList<>((List<Object>) carry.get("messages"));
                    int slot = mode.equals("windowSystem") ? 0 : 1;
                    var message = new LinkedHashMap<>((Map<String, Object>) messages.get(slot));
                    message.put("content", Map.of("instructions", "changed"));
                    messages.set(slot, message);
                    carry.put("messages", messages);
                }
                scopes.put(path, Values.copyOf(carry));
            }
            case "missingSession" -> states.clear();
            case "legacy" -> {
                session.put("formatVersion", 1);
                session.remove("intents");
            }
            case "missingIntent" -> intents.remove(key);
            case "attemptId" -> intent.put("id", UUID.randomUUID().toString());
            case "futureEpoch" -> intent.put("epoch", 99L);
            case "missingBatchParent" ->
                    nodes.entrySet()
                            .removeIf(
                                    entry ->
                                            entry.getValue().identity().nodeId().equals("scatter"));
            case "unsupportedFeedback" -> {
                session.put(
                        "planFeedback",
                        Map.of("feedback", Map.of("hash", "a".repeat(64), "repair", false)));
                session.put("planFeedbackCount", 1);
            }
            case "unsupportedModelTurn" -> {
                var batches = AgentDocuments.object(session.get("batches"));
                var batch = batches.asMap().keySet().iterator().next();
                session.put("batchMode", "MODEL_TURN");
                session.put("batchTurns", Map.of(batch, key));
            }
            case "response" ->
                    model.put(
                            "result",
                            Map.of("action", Map.of("formatVersion", 3, "type", "unknown")));
            default -> throw new AssertionError(mode);
        }
        if (!mode.equals("missingIntent")) intents.put(key, intent);
        if (!mode.equals("legacy")) session.put("intents", intents);
        operations.set(0, model);
        session.put("operations", operations);
        if (!mode.equals("missingSession"))
            states.put(
                    AgentSessionAccess.KEY,
                    new TaskStateSnapshot(saved.revision(), Values.copyOf(session)));
        var candidate =
                new TaskCheckpointView(
                        valid.runId(),
                        valid.ownerEpoch(),
                        true,
                        parameters,
                        states,
                        nodes,
                        scopes,
                        java.util.Map.of());
        int before = sdkCalls.get();
        assertThrows(RuntimeException.class, () -> validator.validateCheckpoint(candidate));
        assertEquals(before, sdkCalls.get());
    }
}
