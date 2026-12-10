package example;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class DurableEvolutionPreflightConsumerTest {
    @TempDir Path directory;
    private static final ObjectMapper JSON = new ObjectMapper();

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        var completion = handle.completion().toCompletableFuture();
        return assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (!completion.isDone()) {
                        var wait =
                                handle.waitSnapshots().values().stream()
                                        .filter(
                                                value ->
                                                        value.phase() == WaitSnapshot.Phase.WAITING)
                                        .findFirst();
                        if (wait.isPresent()) return wait.orElseThrow();
                        Thread.sleep(1);
                    }
                    fail("Agent ended before its generated wait");
                    return null;
                });
    }

    private static final class Store implements RunStore {
        final JdbcRunStore delegate;
        final AtomicInteger claims = new AtomicInteger();
        final AtomicReference<UnaryOperator<StoredRun>> loaded =
                new AtomicReference<>(UnaryOperator.identity());
        final AtomicReference<Runnable> afterClaim = new AtomicReference<>(() -> {});

        Store(JdbcDataSource data) {
            delegate = new JdbcRunStore(data);
        }

        @Override
        public void initialize() {
            delegate.initialize();
        }

        @Override
        public boolean create(StoredRun run) {
            return delegate.create(run);
        }

        @Override
        public Optional<StoredRun> load(UUID id) {
            return delegate.load(id).map(loaded.get());
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            claims.incrementAndGet();
            var result = delegate.claim(id, revision, epoch);
            afterClaim.get().run();
            return result;
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            return delegate.commit(commit);
        }

        @Override
        public boolean hasReceived(UUID id, UUID event) {
            return delegate.hasReceived(id, event);
        }

        @Override
        public List<StoredEvent> pendingEvents(UUID id, long after, int limit) {
            return delegate.pendingEvents(id, after, limit);
        }

        @Override
        public boolean acknowledge(UUID id, long epoch, UUID event) {
            return delegate.acknowledge(id, epoch, event);
        }

        @Override
        public int pruneAcknowledged(UUID id, long epoch, long through, int limit) {
            return delegate.pruneAcknowledged(id, epoch, through, limit);
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    private static StoredRun corrupt(StoredRun saved, String scenario) {
        var document = (ObjectNode) JSON.valueToTree(saved.checkpoint().asMap());
        var operation =
                document.required("owner")
                        .required("evolution")
                        .required("operations")
                        .required("operations")
                        .get(0);
        if (scenario.equals("manifest"))
            ((ObjectNode) operation.required("admission").get(0).required("manifest"))
                    .put("definitionHash", "0".repeat(64));
        else if (scenario.equals("taskContract"))
            ((ObjectNode)
                            operation
                                    .required("admission")
                                    .get(0)
                                    .required("manifest")
                                    .required("tasks")
                                    .get(0))
                    .put("version", "99");
        else if (scenario.equals("requestVersion"))
            ((ObjectNode) operation.required("request")).put("formatVersion", 99);
        else if (scenario.equals("bodyTaskVersion")) {
            var request = operation.required("request");
            var node =
                    request.has("patch")
                            ? request.required("patch")
                                    .required("operations")
                                    .get(0)
                                    .required("node")
                            : request.required("document")
                                    .required("graph")
                                    .required("nodes")
                                    .get(0);
            ((ObjectNode) node.required("tasks").get(0)).put("version", "99");
        } else throw new AssertionError(scenario);
        return new StoredRun(
                saved.runId(),
                saved.revision(),
                saved.ownerEpoch(),
                saved.graph(),
                saved.codec(),
                saved.createdAt(),
                saved.deadline(),
                saved.state(),
                saved.suspended(),
                Values.copyOf(
                        JSON.convertValue(
                                document,
                                new com.fasterxml.jackson.core.type.TypeReference<
                                        Map<String, Object>>() {})));
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Stream.of(
                                                "manifest",
                                                "taskContract",
                                                "requestVersion",
                                                "bodyTaskVersion",
                                                "codec",
                                                "missingGraph",
                                                "beforeClaimPermission",
                                                "afterClaimPermission")
                                        .map(scenario -> Arguments.of(mode, scenario)));
    }

    @ParameterizedTest
    @MethodSource("cases")
    void
            installedJarRejectsIncompatibleGeneratedAgentStateBeforeClaimThenResumesTheUnchangedFrameAcrossTwoOwners(
                    GraphEvolutionMode mode, String scenario) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var models = new AtomicInteger();
        var factories = new AtomicInteger();
        var gates = new AtomicInteger();
        var tails = new AtomicInteger();
        var validations = new AtomicInteger();
        var codecValid = new AtomicBoolean(true);
        var allowed = new AtomicBoolean(true);
        var permissions = new CopyOnWriteArrayList<AgentGraphAuthorizationRequest.Stage>();
        var leaf = new TaskReference("consumer.preflight.leaf", "1");
        class Leaf implements CheckpointTaskFactory, ResumableTaskFactory {
            @Override
            public void validateCheckpoint(Values config, TaskCheckpointView view) {
                if (view.restoring()) {
                    validations.incrementAndGet();
                    if (!codecValid.get())
                        throw new IllegalArgumentException("private-missing-codec");
                }
            }

            @Override
            public Task apply(Values config) {
                factories.incrementAndGet();
                return context -> {
                    if (config.require("wait", Boolean.class)) {
                        gates.incrementAndGet();
                        context.setOutput("value", 41);
                        context.requestEventWait(
                                new WaitRequest(
                                        "generated",
                                        Values.empty(),
                                        ConfigurationSchema.anyObject(),
                                        Duration.ofSeconds(40),
                                        1024));
                    } else {
                        tails.incrementAndGet();
                        context.setResult(
                                "answer",
                                context.input("gate").require("value", Integer.class) + 1);
                    }
                };
            }
        }
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        leaf,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                new Leaf());
        var first =
                Values.copyOf(
                        Map.of(
                                "id",
                                "gate",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("execute")
                                        : List.of(),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                leaf.type(),
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("wait", true)))));
        var second =
                Values.copyOf(
                        Map.of(
                                "id",
                                "tail",
                                "dependsOn",
                                List.of("gate"),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                leaf.type(),
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("wait", false)))));
        var proposal =
                mode == GraphEvolutionMode.PATCH_SCOPE
                        ? GraphEvolutionRequest.patch(
                                "recover",
                                0,
                                GraphPatch.builder().addNode(first).addNode(second).build())
                        : new GraphEvolutionRequest(
                                "recover",
                                mode,
                                0,
                                GraphDocument.of(
                                        Values.copyOf(
                                                Map.of(
                                                        "schemaVersion",
                                                        1,
                                                        "nodes",
                                                        List.of(first.asMap(), second.asMap())))),
                                Values.empty(),
                                null,
                                null,
                                merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                null);
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("consumer.preflight.model.query", "1");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Committed plan must not be queried again");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        int turn = models.incrementAndGet();
                        if (turn == 2) {
                            var feedback =
                                    request.context().stream()
                                            .filter(
                                                    message ->
                                                            message.source()
                                                                            == AgentMessage.Source
                                                                                    .RUNTIME
                                                                    && message.content()
                                                                            .get("kind")
                                                                            .filter(
                                                                                    "graphPlan"
                                                                                            ::equals)
                                                                            .isPresent())
                                            .findFirst()
                                            .orElseThrow()
                                            .content();
                            assertEquals("COMPLETED", feedback.require("status", String.class));
                            assertEquals(mode.name(), feedback.require("mode", String.class));
                        }
                        assertTrue(turn <= 2);
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        turn == 1
                                                ? new AgentAction.EvolveGraph(proposal)
                                                : new AgentAction.Finish(Values.of("answer", 42)),
                                        new ModelResponse.Usage(2, 3, 0)));
                    }
                };
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.preflight.handlers")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        var permission =
                new AgentGraphAuthorizationPolicy(
                        new TaskReference("consumer.preflight.permission", "1"),
                        Set.of("graph.execute"),
                        false,
                        request -> {
                            permissions.add(request.stage());
                            assertTrue(
                                    Thread.currentThread().getName().startsWith("merak-worker-"));
                            return allowed.get();
                        });
        var definition =
                new AgentDefinition(
                                new TaskReference("consumer.preflight.model", "1"),
                                model,
                                Values.empty(),
                                "Generate then finish",
                                new ToolRegistry(),
                                Set.of(),
                                Set.of("graph.execute"),
                                ConfigurationSchema.anyObject(),
                                AgentLimits.defaults(),
                                merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                                java.util.Optional.empty())
                        .withGraphPolicy(AgentGraphPolicy.of(policy).withAuthorization(permission));
        var graphs = new GraphRegistry();
        var originalGraph = AgentJobs.graph(definition);
        var published =
                graphs.publish(
                        "consumer.preflight",
                        "1",
                        "consumer.preflight.handlers",
                        originalGraph,
                        "stable");
        var replacement =
                graphs.publish(
                        "consumer.preflight",
                        "2",
                        "consumer.preflight.handlers",
                        originalGraph,
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("preflight").toAbsolutePath()
                        + ";WRITE_DELAY=0");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        try (var connection = data.getConnection();
                var store = new Store(data)) {
            UUID id;
            WaitSnapshot original;
            GraphEvolutionUsage usage;
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(DurabilityOptions.using(store, graphs))
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        AgentJobs.job(
                                                "consumer.preflight",
                                                published,
                                                AgentInput.goal("recover"))));
                id = handle.id();
                original = waiting(handle);
                usage = handle.graphEvolutionUsage().orElseThrow();
                await(engine.suspend(id));
            }
            assertTrue(
                    graphs.compareAndSetAlias(
                            "stable", published.reference(), replacement.reference()));
            assertEquals(
                    replacement.reference(),
                    graphs.resolveAlias("consumer.preflight", "stable").reference());
            var saved = store.delegate.load(id).orElseThrow();
            if (Set.of("manifest", "taskContract", "requestVersion", "bodyTaskVersion")
                    .contains(scenario)) store.loaded.set(value -> corrupt(value, scenario));
            if (scenario.equals("codec")) codecValid.set(false);
            if (scenario.equals("beforeClaimPermission")) allowed.set(false);
            if (scenario.equals("afterClaimPermission"))
                store.afterClaim.set(() -> allowed.set(false));
            int initialPermissions = permissions.size();
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(
                                            DurabilityOptions.using(
                                                    store,
                                                    scenario.equals("missingGraph")
                                                            ? new GraphRegistry()
                                                            : graphs))
                                    .build())) {
                var failure =
                        assertInstanceOf(
                                DurabilityException.class,
                                assertThrows(
                                                ExecutionException.class,
                                                () -> await(engine.resume(id)))
                                        .getCause());
                assertEquals(
                        scenario.endsWith("Permission")
                                ? DurabilityException.Reason.PREFLIGHT
                                : DurabilityException.Reason.INVALID_CHECKPOINT,
                        failure.reason());
                assertNull(failure.getCause());
                assertFalse(failure.toString().contains("private-"));
                assertEquals(scenario.equals("afterClaimPermission") ? 1 : 0, store.claims.get());
                var after = store.delegate.load(id).orElseThrow();
                if (scenario.equals("afterClaimPermission")) {
                    assertEquals(saved.ownerEpoch() + 1, after.ownerEpoch());
                    assertEquals(saved.revision() + 1, after.revision());
                    assertEquals(saved.checkpoint(), after.checkpoint());
                } else assertEquals(saved, after);
                assertEquals(0, engine.activeJobCount());
                assertEquals(0, engine.resourceStatistics().admittedNodes());
                assertEquals(0, engine.resourceStatistics().retainedAttemptRecords());
                assertEquals(1, models.get());
                assertEquals(1, factories.get());
                assertEquals(1, gates.get());
                assertEquals(0, tails.get());
                if (scenario.equals("codec")) assertTrue(validations.get() > 0);
                if (scenario.endsWith("Permission"))
                    assertTrue(
                            permissions
                                    .subList(initialPermissions, permissions.size())
                                    .contains(
                                            AgentGraphAuthorizationRequest.Stage.BEFORE_RECOVERY));
            }
            store.loaded.set(UnaryOperator.identity());
            store.afterClaim.set(() -> {});
            codecValid.set(true);
            allowed.set(true);
            for (int takeover = 0; takeover < 2; takeover++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    assertEquals(published.reference(), handle.graphReference().orElseThrow());
                    assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
                    assertEquals(original.waitId(), wait.waitId());
                    assertEquals(original.expiresAt(), wait.expiresAt());
                    assertEquals(original.attempt().id(), wait.attempt().id());
                    assertEquals(1, models.get());
                    assertEquals(1, factories.get());
                    assertEquals(1, gates.get());
                    assertEquals(0, tails.get());
                    assertEquals(
                            EventReceipt.Status.WRONG_IDENTITY,
                            await(handle.signal(original.event(UUID.randomUUID(), Values.empty())))
                                    .status());
                    if (takeover == 0) await(engine.suspend(id));
                    else {
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        var agent = AgentResult.from(result.result());
                        assertEquals(42, agent.output().require("answer", Integer.class));
                        assertEquals(2, agent.usage().modelCalls());
                        assertEquals(10, agent.usage().spentTokens().intValueExact());
                        assertEquals(2, models.get());
                        assertEquals(2, factories.get());
                        assertEquals(1, tails.get());
                        assertEquals(
                                1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                        assertEquals(saved.graph(), store.delegate.load(id).orElseThrow().graph());
                        assertEquals(
                                saved.deadline(), store.delegate.load(id).orElseThrow().deadline());
                    }
                }
        }
    }
}
