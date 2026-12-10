package merak;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.lang.reflect.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class DurableResumePreflightTest {
    private static final AtomicInteger factories = new AtomicInteger();
    private static final MerakConfigurator CONFIG =
            merak.RuntimeTestConfiguration.builder().workerThreads(1).queueCapacity(32).build();
    private static JdbcRunStore store;
    private static StoredRun saved;
    private static GraphRegistry original;

    private static GraphRegistry graphs(String taskVersion, String handler, String configuration) {
        var reference = new TaskReference("wait", taskVersion);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context ->
                                            context.requestEventWait(
                                                    new WaitRequest(
                                                            "continue",
                                                            Values.empty(),
                                                            ConfigurationSchema.anyObject(),
                                                            Duration.ofSeconds(40),
                                                            1024));
                                });
        var graphs = new GraphRegistry();
        graphs.publish(
                "resume",
                "1",
                handler,
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                tasks.bind(reference, Values.of("tag", configuration)))
                        .build(),
                null);
        return graphs;
    }

    @BeforeAll
    static void suspendOriginalRun() throws Exception {
        original = graphs("1", "handlers.1", "original");
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        store = new JdbcRunStore(data);
        try (var engine =
                MerakEngine.createAndStart(
                        CONFIG.toBuilder()
                                .extensions(new ExtensionRegistry())
                                .durability(DurabilityOptions.using(store, original))
                                .build())) {
            var handle =
                    engine.submitDurable(
                                    MerakJob.of(
                                                    "resume",
                                                    original.resolveVersion("resume", "1").graph())
                                            .withTimeout(Duration.ofSeconds(45)))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
            while (handle.waitSnapshots().isEmpty() && System.nanoTime() < until) Thread.sleep(2);
            assertFalse(handle.waitSnapshots().isEmpty());
            engine.suspend(handle.id()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            saved = store.load(handle.id()).orElseThrow();
            assertTrue(saved.suspended());
            assertEquals(1, factories.get());
        }
    }

    @AfterAll
    static void closeStore() {
        if (store != null) store.close();
    }

    @Order(1)
    @ParameterizedTest
    @ValueSource(
            strings = {
                "missingGraph",
                "graphId",
                "graphVersion",
                "schema",
                "hash",
                "handlerReference",
                "handlerDeployment",
                "taskVersion",
                "configuration",
                "codec",
                "negativeTimeout",
                "parameters",
                "revisionOverflow",
                "epochOverflow",
                "storeFailure",
                "loadedIdentity",
                "outerState"
            })
    void incompatibleDefinitionsAndMalformedDataFailBeforeClaimOrFactory(String mode)
            throws Exception {
        var registry =
                switch (mode) {
                    case "missingGraph" -> new GraphRegistry();
                    case "handlerDeployment" -> graphs("1", "handlers.2", "original");
                    case "taskVersion" -> graphs("2", "handlers.1", "original");
                    case "configuration" -> graphs("1", "handlers.1", "changed");
                    default -> original;
                };
        var claims = new AtomicInteger();
        int before = factories.get();
        var view =
                (RunStore)
                        Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {RunStore.class},
                                (proxy, method, args) -> {
                                    if (method.getName().equals("claim")) {
                                        claims.incrementAndGet();
                                        throw new AssertionError(
                                                "Invalid source must not reach claim");
                                    }
                                    if (mode.equals("storeFailure")
                                            && method.getName().equals("load"))
                                        throw new IllegalStateException("private_payload");
                                    var result = invoke(store, method, args);
                                    if (method.getName().equals("load"))
                                        return Optional.of(altered(mode));
                                    return result;
                                });
        try (var engine =
                MerakEngine.createAndStart(
                        CONFIG.toBuilder()
                                .extensions(new ExtensionRegistry())
                                .durability(DurabilityOptions.using(view, registry))
                                .build())) {
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    engine.resume(saved.runId())
                                            .toCompletableFuture()
                                            .get(7, TimeUnit.SECONDS));
            var cause = assertInstanceOf(DurabilityException.class, failure.getCause());
            assertEquals(
                    mode.equals("storeFailure")
                            ? DurabilityException.Reason.UNAVAILABLE
                            : DurabilityException.Reason.INVALID_CHECKPOINT,
                    cause.reason());
            assertNull(cause.getCause());
            assertFalse(cause.toString().contains("private_payload"));
            assertEquals(0, claims.get());
            assertEquals(before, factories.get());
            assertEquals(saved, store.load(saved.runId()).orElseThrow());
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, engine.resourceStatistics().admittedNodes());
        }
    }

    @Order(2)
    @Test
    void unchangedOriginalStillResumesWithoutRepeatingTheWaitingTask() throws Exception {
        int before = factories.get();
        try (var engine =
                MerakEngine.createAndStart(
                        CONFIG.toBuilder()
                                .extensions(new ExtensionRegistry())
                                .durability(DurabilityOptions.using(store, original))
                                .build())) {
            var handle =
                    engine.resume(saved.runId()).toCompletableFuture().get(7, TimeUnit.SECONDS);
            var wait =
                    handle.waitSnapshots().values().stream()
                            .filter(row -> row.phase() == WaitSnapshot.Phase.WAITING)
                            .findFirst()
                            .orElseThrow();
            assertEquals(saved.ownerEpoch() + 1, wait.attempt().ownerEpoch());
            assertEquals(before, factories.get());
            assertEquals(
                    EventReceipt.Status.ACCEPTED,
                    handle.signal(wait.event(UUID.randomUUID(), Values.empty()))
                            .toCompletableFuture()
                            .get(7, TimeUnit.SECONDS)
                            .status());
            assertTrue(handle.await().isSucceed());
            assertEquals(before, factories.get());
            assertEquals(RunState.SUCCEEDED, store.load(saved.runId()).orElseThrow().state());
        }
    }

    private static StoredRun altered(String mode) {
        var ref = saved.graph();
        GraphReference graph =
                switch (mode) {
                    case "graphId" ->
                            new GraphReference(
                                    "missing",
                                    ref.graphVersion(),
                                    ref.schemaVersion(),
                                    ref.definitionHash(),
                                    ref.handlerVersion());
                    case "graphVersion" ->
                            new GraphReference(
                                    ref.graphId(),
                                    "missing",
                                    ref.schemaVersion(),
                                    ref.definitionHash(),
                                    ref.handlerVersion());
                    case "schema" ->
                            new GraphReference(
                                    ref.graphId(),
                                    ref.graphVersion(),
                                    2,
                                    ref.definitionHash(),
                                    ref.handlerVersion());
                    case "hash" ->
                            new GraphReference(
                                    ref.graphId(),
                                    ref.graphVersion(),
                                    ref.schemaVersion(),
                                    "0".repeat(64),
                                    ref.handlerVersion());
                    case "handlerReference" ->
                            new GraphReference(
                                    ref.graphId(),
                                    ref.graphVersion(),
                                    ref.schemaVersion(),
                                    ref.definitionHash(),
                                    "missing");
                    default -> ref;
                };
        var codec =
                mode.equals("codec") ? new TaskReference("private_payload", "99") : saved.codec();
        var checkpoint = saved.checkpoint();
        if (mode.equals("negativeTimeout") || mode.equals("parameters")) {
            var owner = new LinkedHashMap<String, Object>();
            saved.checkpoint()
                    .require("owner", Map.class)
                    .forEach((key, value) -> owner.put((String) key, value));
            if (mode.equals("negativeTimeout")) owner.put("timeoutNanos", -1L);
            else owner.put("parameters", List.of("private_payload"));
            var data = new LinkedHashMap<>(checkpoint.asMap());
            data.put("owner", owner);
            checkpoint = Values.copyOf(data);
        }
        return new StoredRun(
                mode.equals("loadedIdentity") ? UUID.randomUUID() : saved.runId(),
                mode.equals("revisionOverflow") ? Long.MAX_VALUE : saved.revision(),
                mode.equals("epochOverflow") ? Long.MAX_VALUE : saved.ownerEpoch(),
                graph,
                codec,
                saved.createdAt(),
                saved.deadline(),
                mode.equals("outerState") ? RunState.RUNNING : saved.state(),
                saved.suspended(),
                checkpoint);
    }

    private static Object invoke(Object target, Method method, Object[] arguments)
            throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }
}
