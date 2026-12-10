package example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import merak.*;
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
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(45)
class DurableEvolutionTransactionConsumerTest {
    @TempDir Path directory;
    private static final ObjectMapper JSON = new ObjectMapper();

    private enum Boundary {
        CONFIRMED,
        BEFORE_WRITE,
        AFTER_WRITE,
        LATE_WRITE
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(8, TimeUnit.SECONDS);
    }

    private static JsonNode json(Values data) {
        return JSON.valueToTree(data.asMap());
    }

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    private static WaitSnapshot waiting(JobHandle handle) {
        assertTimeoutPreemptively(
                Duration.ofSeconds(8),
                () -> {
                    while (handle.waitSnapshots().values().stream()
                            .noneMatch(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)) {
                        assertFalse(handle.snapshot().orElseThrow().state().terminal());
                        Thread.sleep(1);
                    }
                });
        return handle.waitSnapshots().values().stream()
                .filter(wait -> wait.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private static boolean applied(StoreCommit commit) {
        return commit.outbox().stream()
                .anyMatch(
                        event -> {
                            for (var task : json(event.metadata()).path("taskEvent"))
                                if (task.path("namespace").asText().equals("merak.graph")
                                        && task.path("type").asText().equals("EVOLUTION")
                                        && task.path("metadata")
                                                .path("phase")
                                                .asText()
                                                .equals("APPLIED")) return true;
                            return false;
                        });
    }

    private static final class Store implements RunStore {
        final JdbcRunStore delegate;
        final Boundary boundary;
        final CountDownLatch entered = new CountDownLatch(1),
                release = new CountDownLatch(1),
                finished = new CountDownLatch(1);
        final AtomicReference<StoreCommit> candidate = new AtomicReference<>();
        final AtomicBoolean injected = new AtomicBoolean();

        Store(JdbcDataSource data, Boundary boundary) {
            delegate = new JdbcRunStore(data);
            this.boundary = boundary;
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
            return delegate.load(id);
        }

        @Override
        public Optional<StoredRun> claim(UUID id, long revision, long epoch) {
            return delegate.claim(id, revision, epoch);
        }

        @Override
        public WriteResult commit(StoreCommit commit) {
            if (!applied(commit) || !injected.compareAndSet(false, true))
                return delegate.commit(commit);
            candidate.set(commit);
            entered.countDown();
            boolean interrupted = false;
            try {
                // A timed-out storage call may still commit: keep that real uncertainty observable.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                for (; ; )
                    try {
                        if (!release.await(
                                Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS))
                            throw new IllegalStateException("Commit gate expired");
                        break;
                    } catch (InterruptedException ignored) {
                        interrupted = true;
                    }
                if (boundary == Boundary.BEFORE_WRITE)
                    throw new IllegalStateException("private-before-write");
                var result = delegate.commit(commit);
                if (boundary == Boundary.AFTER_WRITE)
                    throw new IllegalStateException("private-after-write");
                return result;
            } finally {
                finished.countDown();
                if (interrupted) Thread.currentThread().interrupt();
            }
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
            release.countDown();
            delegate.close();
        }
    }

    private static Stream<Arguments> cases() {
        return Arrays.stream(GraphEvolutionMode.values())
                .flatMap(
                        mode ->
                                Arrays.stream(Boundary.values())
                                        .map(boundary -> Arguments.of(mode, boundary)));
    }

    private static void assertCandidate(
            StoreCommit commit,
            GraphEvolutionRequest request,
            GraphEvolutionPolicy policy,
            TaskReference leaf) {
        var owner = json(commit.next().checkpoint()).required("owner");
        var operations = owner.required("evolution").required("operations");
        assertEquals(1, operations.required("admissionSequence").asInt());
        assertEquals(1, operations.path("operations").size());
        var operation = operations.path("operations").get(0);
        assertTrue(operation.path("accepted").asBoolean());
        assertEquals(request.proposalHash(), operation.path("proposalHash").asText());
        assertEquals(policy.contractHash(), operation.path("policyHash").asText());
        var frozen = operation.path("request");
        assertEquals(request.mode().name(), frozen.path("mode").asText());
        assertEquals(request.operationId(), frozen.path("operationId").asText());
        assertEquals(0, frozen.path("expectedTopologyRevision").asLong());
        assertEquals(
                json(
                        request.patch() == null
                                ? request.document().toValues()
                                : request.patch().toValues()),
                frozen.path(request.patch() == null ? "document" : "patch"));
        assertEquals(
                request.admissionDeadline().toString(),
                frozen.path("admissionDeadline").get(0).asText());
        assertEquals(1, operation.path("admission").size());
        var admission = operation.path("admission").get(0);
        var manifest =
                GraphBindingManifest.fromValues(
                        Values.copyOf(
                                JSON.convertValue(
                                        admission.path("manifest"),
                                        new com.fasterxml.jackson.core.type.TypeReference<
                                                Map<String, Object>>() {})));
        assertEquals(request.contentHash(), manifest.documentHash());
        assertEquals(policy.contractHash(), manifest.policyHash());
        assertEquals(
                List.of(leaf),
                manifest.tasks().stream()
                        .map(GraphBindingManifest.TaskContract::reference)
                        .toList());
        var budget = owner.required("resources").required("evolution");
        assertEquals(1, budget.path("proposals").asInt());
        assertEquals(1, budget.path("applied").asInt());
        assertEquals(request.documentBytes(), budget.path("bytes").asInt());
        assertEquals(2, budget.path("nodes").asInt());
        assertEquals(admission.path("nodes"), budget.path("nodes"));
        assertEquals(admission.path("edges"), budget.path("edges"));
        String scope = admission.path("scope").asText();
        JsonNode coordinator = null;
        for (var row : owner.path("scopes"))
            if (row.path("path").asText().equals(scope)) coordinator = row.path("coordinator");
        assertNotNull(coordinator);
        assertEquals(
                request.mode() == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                coordinator.required("topology").required("revision").asInt());
        assertEquals(
                request.mode() == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                coordinator.required("topology").required("retired").size());
        var future = coordinator.required("nodes").required("future");
        assertEquals(1, future.required("attempts").asInt());
        assertEquals("QUEUED", future.required("state").asText());
        boolean history = false;
        for (var row : owner.path("scopeHistory").path("scopes"))
            if (row.path("origin").path("path").asText().equals(scope)) {
                assertEquals(coordinator.path("topology"), row.path("topology"));
                assertEquals(
                        manifest.handlerVersion(),
                        row.required("origin").required("handlerVersion").asText());
                assertEquals(manifest.definitionHash(), row.required("effectiveHash").asText());
                history = true;
            }
        assertTrue(history);
        assertTrue(coordinator.required("definitionHash").asText().matches("[a-f0-9]{64}"));
        assertTrue(applied(commit));
        assertTrue(
                commit.outbox().stream()
                        .allMatch(event -> event.revision() == commit.next().revision()));
        assertEquals(1, commit.next().ownerEpoch());
        assertFalse(commit.next().state().terminal());
    }

    @ParameterizedTest
    @MethodSource("cases")
    void
            installedJarCommitsGeneratedStructureLedgerAndOutboxTogetherAndRecoversBothSidesOfLostAcknowledgement(
                    GraphEvolutionMode mode, Boundary boundary) throws Exception {
        assertTrue(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"));
        var planners = new AtomicInteger();
        var factories = new AtomicInteger();
        var gates = new AtomicInteger();
        var tails = new AtomicInteger();
        var obsolete = new AtomicInteger();
        var leaf = new TaskReference("consumer.transaction.leaf", "1");
        var planner = new TaskReference("consumer.transaction.planner", "1");
        var old = new TaskReference("consumer.transaction.old", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(leaf),
                                (ResumableTaskFactory)
                                        configuration -> {
                                            factories.incrementAndGet();
                                            return context -> {
                                                if (configuration.require("wait", Boolean.class)) {
                                                    gates.incrementAndGet();
                                                    context.setOutput("value", 41);
                                                    context.requestEventWait(
                                                            new WaitRequest(
                                                                    "transaction.finish",
                                                                    Values.empty(),
                                                                    ConfigurationSchema.anyObject(),
                                                                    Duration.ofSeconds(30),
                                                                    1024));
                                                } else {
                                                    tails.incrementAndGet();
                                                    context.setResult(
                                                            "answer",
                                                            context.input("future")
                                                                            .require(
                                                                                    "value",
                                                                                    Integer.class)
                                                                    + 1);
                                                }
                                            };
                                        })
                        .registerVersion(
                                pure(old),
                                (ResumableTaskFactory)
                                        configuration -> context -> obsolete.incrementAndGet());
        var first =
                Values.copyOf(
                        Map.of(
                                "id",
                                "future",
                                "dependsOn",
                                mode == GraphEvolutionMode.PATCH_SCOPE
                                        ? List.of("planner")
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
                                List.of("future"),
                                "tasks",
                                List.of(
                                        Map.of(
                                                "type",
                                                leaf.type(),
                                                "version",
                                                "1",
                                                "config",
                                                Map.of("wait", false)))));
        var request =
                (mode == GraphEvolutionMode.PATCH_SCOPE
                                ? GraphEvolutionRequest.patch(
                                        "transaction",
                                        0,
                                        GraphPatch.builder()
                                                .replaceNode(first)
                                                .addNode(second)
                                                .build())
                                : new GraphEvolutionRequest(
                                        "transaction",
                                        mode,
                                        0,
                                        GraphDocument.of(
                                                Values.copyOf(
                                                        Map.of(
                                                                "schemaVersion",
                                                                1,
                                                                "nodes",
                                                                List.of(
                                                                        first.asMap(),
                                                                        second.asMap())))),
                                        Values.empty(),
                                        null,
                                        null,
                                        merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE,
                                        null))
                        .withAdmissionDeadline(java.time.Instant.now().plusSeconds(30));
        var policy =
                GraphEvolutionPolicy.builder(tasks, "consumer.transaction.handlers")
                        .allowTask(leaf)
                        .modes(Set.of(mode))
                        .build();
        tasks.registerVersion(
                pure(planner),
                (ResumableTaskFactory)
                        configuration ->
                                context -> {
                                    planners.incrementAndGet();
                                    context.requestGraphEvolution(request);
                                });
        var builder =
                ActorAgentGraph.builder()
                        .evolvingNode(
                                "planner", List.of(), policy, tasks.bind(planner, Values.empty()));
        if (mode == GraphEvolutionMode.PATCH_SCOPE)
            builder.node("future", List.of("planner"), tasks.bind(old, Values.empty()));
        if (mode == GraphEvolutionMode.EXECUTE_SUBGRAPH
                || mode == GraphEvolutionMode.REWRITE_SELF) {
            var merge = new TaskReference("consumer.transaction.merge", "1");
            tasks.registerVersion(
                    pure(merge),
                    (ResumableTaskFactory)
                            configuration ->
                                    context ->
                                            context.setResult(
                                                    "answer",
                                                    GraphEvolutionResult.from(
                                                                    context.input("planner"))
                                                            .result()
                                                            .require("answer", Integer.class)));
            builder.node("merge", List.of("planner"), tasks.bind(merge, Values.empty()));
        }
        var graphs = new GraphRegistry();
        var published =
                graphs.publish(
                        "consumer.transaction",
                        "1",
                        "consumer.transaction.handlers",
                        builder.build(),
                        null);
        var data = new JdbcDataSource();
        data.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("transaction").toAbsolutePath()
                        + ";WRITE_DELAY=0");
        var config = MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();
        UUID id;
        try (var connection = data.getConnection();
                var store = new Store(data, boundary)) {
            var options =
                    new DurabilityOptions(
                            store,
                            graphs,
                            2,
                            128,
                            256,
                            128,
                            Duration.ofSeconds(boundary == Boundary.LATE_WRITE ? 2 : 10));
            try (var engine =
                    MerakEngine.createAndStart(
                            config.toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .durability(options)
                                    .build())) {
                var handle =
                        await(
                                engine.submitDurable(
                                        MerakJob.published("consumer.transaction", published)
                                                .withTimeout(Duration.ofSeconds(40))));
                id = handle.id();
                try {
                    assertTrue(store.entered.await(8, TimeUnit.SECONDS));
                    var candidate = store.candidate.get();
                    assertCandidate(candidate, request, policy, leaf);
                    var previous = store.load(id).orElseThrow();
                    assertEquals(candidate.expectedRevision(), previous.revision());
                    assertEquals(0, factories.get());
                    assertEquals(0, gates.get());
                    assertEquals(0, tails.get());
                    assertEquals(0, obsolete.get());
                    assertTrue(
                            handle.graphEvolutions(8, 65536).operations().stream()
                                    .noneMatch(GraphEvolutionSnapshot::accepted));
                    assertEquals(0, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                    assertEquals(0, handle.topologySnapshot("/", -1).orElseThrow().revision());
                    assertTrue(
                            store.pendingEvents(id, 0, 128).stream()
                                    .noneMatch(
                                            event ->
                                                    candidate.outbox().stream()
                                                            .anyMatch(
                                                                    next ->
                                                                            next.eventId()
                                                                                    .equals(
                                                                                            event
                                                                                                    .eventId()))));
                    if (boundary == Boundary.LATE_WRITE) {
                        assertInstanceOf(
                                DurabilityException.class,
                                assertThrows(
                                                ExecutionException.class,
                                                () -> await(handle.completion()))
                                        .getCause());
                        assertEquals(previous, store.load(id).orElseThrow());
                        assertEquals(0, factories.get());
                    }
                } finally {
                    store.release.countDown();
                }
                assertTrue(store.finished.await(8, TimeUnit.SECONDS));
                if (boundary == Boundary.CONFIRMED) {
                    waiting(handle);
                    await(engine.suspend(id));
                } else if (boundary != Boundary.LATE_WRITE) {
                    var failure =
                            assertInstanceOf(
                                    DurabilityException.class,
                                    assertThrows(
                                                    ExecutionException.class,
                                                    () -> await(handle.completion()))
                                            .getCause());
                    assertEquals(DurabilityException.Reason.UNKNOWN_COMMIT, failure.reason());
                    assertFalse(failure.toString().contains("private-"));
                }
                if (boundary != Boundary.CONFIRMED) {
                    assertEquals(0, factories.get());
                    assertTrue(
                            handle.graphEvolutions(8, 65536).operations().stream()
                                    .noneMatch(GraphEvolutionSnapshot::accepted));
                    assertEquals(
                            boundary != Boundary.BEFORE_WRITE,
                            store.pendingEvents(id, 0, 128).stream()
                                    .anyMatch(
                                            event ->
                                                    store.candidate.get().outbox().stream()
                                                            .anyMatch(
                                                                    next ->
                                                                            next.eventId()
                                                                                    .equals(
                                                                                            event
                                                                                                    .eventId()))));
                }
            }
            WaitSnapshot original = null;
            GraphEvolutionUsage usage = null;
            ScopeTopologySnapshot topology = null;
            for (int takeover = 0; takeover < 2; takeover++)
                try (var engine =
                        MerakEngine.createAndStart(
                                config.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build())) {
                    var handle = await(engine.resume(id));
                    var wait = waiting(handle);
                    var row = handle.graphEvolutions(1, 10000).operations().get(0);
                    assertTrue(row.accepted());
                    assertEquals(request.proposalHash(), row.proposalHash());
                    assertEquals(request.contentHash(), row.contentHash());
                    assertEquals(1, planners.get());
                    assertEquals(1, gates.get());
                    assertEquals(1, factories.get());
                    assertEquals(0, tails.get());
                    assertEquals(0, obsolete.get());
                    String scope =
                            mode == GraphEvolutionMode.PATCH_SCOPE
                                    ? "/"
                                    : "/e." + row.sourceAttempt().id() + "/";
                    var current = handle.topologySnapshot(scope, -1).orElseThrow();
                    assertEquals(
                            mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0, current.revision());
                    assertEquals(
                            mode == GraphEvolutionMode.PATCH_SCOPE ? 1 : 0,
                            current.active().get("future").node().identity().generation());
                    if (takeover == 0) {
                        original = wait;
                        usage = handle.graphEvolutionUsage().orElseThrow();
                        topology = current;
                        await(engine.suspend(id));
                    } else {
                        assertEquals(original.waitId(), wait.waitId());
                        assertEquals(original.expiresAt(), wait.expiresAt());
                        assertEquals(original.attempt().id(), wait.attempt().id());
                        assertEquals(usage, handle.graphEvolutionUsage().orElseThrow());
                        assertEquals(topology.retired(), current.retired());
                        for (var node : topology.active().keySet()) {
                            assertEquals(
                                    topology.active().get(node).instanceId(),
                                    current.active().get(node).instanceId());
                            assertEquals(
                                    topology.active().get(node).declarationIndex(),
                                    current.active().get(node).declarationIndex());
                        }
                        assertEquals(
                                EventReceipt.Status.WRONG_IDENTITY,
                                await(
                                                handle.signal(
                                                        original.event(
                                                                UUID.randomUUID(), Values.empty())))
                                        .status());
                        assertEquals(
                                EventReceipt.Status.ACCEPTED,
                                await(handle.signal(wait.event(UUID.randomUUID(), Values.empty())))
                                        .status());
                        var result = await(handle.completion());
                        assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
                        assertEquals(42, result.result().get("answer", Integer.class).get());
                        assertEquals(2, factories.get());
                        assertEquals(1, tails.get());
                        assertEquals(
                                1, handle.graphEvolutionUsage().orElseThrow().appliedOperations());
                        var events = store.pendingEvents(id, 0, 128);
                        var ids = new HashSet<UUID>();
                        int applied = 0;
                        long sequence = 0;
                        for (var event : events) {
                            assertEquals(++sequence, event.sequence());
                            assertTrue(ids.add(event.eventId()));
                            for (var task : json(event.metadata()).path("taskEvent"))
                                if (task.path("namespace").asText().equals("merak.graph")
                                        && task.path("metadata")
                                                .path("phase")
                                                .asText()
                                                .equals("APPLIED")) applied++;
                        }
                        assertEquals(1, applied);
                        assertTrue(store.load(id).orElseThrow().state().terminal());
                    }
                }
        }
    }
}
