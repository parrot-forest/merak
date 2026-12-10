package merak.agent;

import merak.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.*;
import java.io.*;
import java.lang.reflect.*;
import java.math.BigInteger;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

/** 坏模型响应已结算而节点尚未完成的真实强杀，不把坏动作保存在可恢复状态中。 */
@Timeout(35)
public class AgentInvalidResponseCrashTest {
    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    private record Fixture(AgentDefinition definition, GraphRegistry graphs, MerakJob job) {}

    private static JdbcRunStore store(Path directory) {
        var source = new JdbcDataSource();
        source.setURL(
                "jdbc:h2:file:"
                        + directory.resolve("run")
                        + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000");
        return new JdbcRunStore(source);
    }

    private static Fixture fixture(Path directory) {
        var model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("invalid.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) throws IOException {
                        Files.writeString(
                                directory.resolve("calls"),
                                "called\n",
                                StandardOpenOption.CREATE,
                                StandardOpenOption.APPEND);
                        return CompletableFuture.completedStage(
                                new ModelResponse(
                                        new AgentAction.Finish(Values.of("answer", "wrong")),
                                        new ModelResponse.Usage(2, 3, 1)));
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError(
                                "Completed response must not query or invoke the model again");
                    }
                };
        var schema =
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"required\":[\"answer\"],\"properties\":{\"answer\":{\"type\":\"integer\"}},\"additionalProperties\":false}");
        var limits =
                AgentLimits.defaults().toBuilder()
                        .maxTurns(3)
                        .maxTokens(100)
                        .maxEstimatedCostMicros(100)
                        .modelTokenReservation(20)
                        .modelCostReservationMicros(5)
                        .modelTimeout(Duration.ofSeconds(20))
                        .deadline(Duration.ofSeconds(45))
                        .build();
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        model,
                        Values.empty(),
                        "rules",
                        new ToolRegistry(),
                        Set.of(),
                        Set.of(),
                        schema,
                        limits,
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        var graphs = new GraphRegistry();
        var published =
                graphs.publish("invalid", "1", "handlers.1", AgentJobs.graph(definition), null);
        return new Fixture(
                definition, graphs, AgentJobs.job("invalid", published, AgentInput.goal("answer")));
    }

    private static MerakEngine engine(RunStore store, Fixture fixture) {
        return MerakEngine.createAndStart(
                merak.RuntimeTestConfiguration.builder()
                        .workerThreads(1)
                        .maxMaterializedNodes(1)
                        .build()
                        .toBuilder()
                        .extensions(new ExtensionRegistry())
                        .durability(DurabilityOptions.using(store, fixture.graphs()))
                        .build());
    }

    private static boolean recordedFailure(StoreCommit commit) {
        if (commit.next().state().terminal()) return false;
        var owner = AgentDocuments.object(commit.next().checkpoint().get("owner").orElseThrow());
        var states = owner.get("taskStates").map(AgentDocuments::object).orElse(Values.empty());
        var row = states.get(AgentSessionAccess.KEY).map(AgentDocuments::object);
        if (row.isEmpty()) return false;
        var session = AgentDocuments.object(row.get().get("data").orElseThrow());
        for (Object raw : (List<?>) session.require("operations", List.class)) {
            var operation = AgentDocuments.object(raw);
            if (AgentDocuments.object(operation.get("result").orElseThrow())
                    .get("failureType")
                    .isPresent()) return true;
        }
        return false;
    }

    @Test
    void committedInvalidResponseResumesAsExplicitFailureWithoutReinvocationOrDuplicateBilling()
            throws Exception {
        var child =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                getClass().getName(),
                                directory.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(directory.resolve("child.log").toFile())
                        .start();
        try {
            var boundary = directory.resolve("boundary");
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (!Files.exists(boundary) && child.isAlive() && System.nanoTime() < until)
                Thread.sleep(5);
            assertTrue(
                    Files.exists(boundary),
                    () -> {
                        try {
                            return Files.readString(directory.resolve("child.log"));
                        } catch (IOException failure) {
                            return failure.toString();
                        }
                    });
            var id = UUID.fromString(Files.readString(boundary).strip());
            child.destroyForcibly();
            assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            var fixture = fixture(directory);
            try (var store = store(directory);
                    var engine = engine(store, fixture)) {
                assertFalse(store.load(id).orElseThrow().state().terminal());
                var handle = engine.resume(id).toCompletableFuture().get(7, TimeUnit.SECONDS);
                var result = handle.await();
                assertEquals(MerakJobResult.Status.FAILED, result.status());
                assertEquals("INVALID_PROVIDER_RESPONSE", result.cause().getMessage());
                assertEquals(1, Files.readAllLines(directory.resolve("calls")).size());
                var data =
                        engine.terminalTaskState(id, 2)
                                .read(AgentSessionAccess.KEY)
                                .toCompletableFuture()
                                .get(7, TimeUnit.SECONDS)
                                .data();
                var session =
                        AgentSessionState.restore(
                                data.require("contract", String.class),
                                fixture.definition().limits(),
                                List.of(),
                                data);
                assertTrue(session.usage().sealed());
                assertEquals(1, session.usage().modelCalls());
                assertEquals(BigInteger.valueOf(5), session.usage().spentTokens());
                assertEquals(BigInteger.ONE, session.usage().spentEstimatedCostMicros());
                assertEquals(0, session.usage().uncertainRequests());
                assertEquals(BigInteger.ZERO, session.usage().reservedTokens());
                assertEquals(
                        Set.of("failureType"),
                        session.operations().get(0).result().asMap().keySet());
                assertEquals(RunState.FAILED, store.load(id).orElseThrow().state());
            }
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        var directory = Path.of(args[0]);
        var fixture = fixture(directory);
        try (var store = store(directory)) {
            RunStore gated =
                    (RunStore)
                            Proxy.newProxyInstance(
                                    RunStore.class.getClassLoader(),
                                    new Class<?>[] {RunStore.class},
                                    (proxy, method, arguments) -> {
                                        boolean gate =
                                                method.getName().equals("commit")
                                                        && recordedFailure(
                                                                (StoreCommit) arguments[0]);
                                        try {
                                            var result = method.invoke(store, arguments);
                                            if (gate) {
                                                Files.writeString(
                                                        directory.resolve("boundary.tmp"),
                                                        ((StoreCommit) arguments[0])
                                                                .next()
                                                                .runId()
                                                                .toString());
                                                Files.move(
                                                        directory.resolve("boundary.tmp"),
                                                        directory.resolve("boundary"),
                                                        StandardCopyOption.ATOMIC_MOVE);
                                                new CountDownLatch(1).await();
                                            }
                                            return result;
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            try (var engine = engine(gated, fixture)) {
                engine.submitDurable(fixture.job()).toCompletableFuture().get(10, TimeUnit.SECONDS);
                new CountDownLatch(1).await();
            }
        }
    }
}
