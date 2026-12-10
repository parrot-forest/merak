package merak;

import com.fasterxml.jackson.databind.ObjectMapper;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import java.lang.reflect.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared fixture source compiled separately against the actual pre-evolution P9 JAR. */
public final class HistoricalCheckpointFixture {
    static final Duration LIFETIME = Duration.ofDays(3650);
    static final List<String> SHAPES =
            List.of(
                    "static",
                    "fanout-active",
                    "fanout-closed",
                    "loop-active",
                    "loop-closed",
                    "agent");
    static final MerakConfigurator CONFIG =
            MerakConfigurator.builder().workerThreads(1).maxMaterializedNodes(1).build();

    record Fixture(
            GraphRegistry graphs,
            PublishedGraph published,
            MerakJob job,
            AtomicInteger sources,
            AtomicInteger children,
            AtomicInteger finishes,
            AtomicInteger models) {}

    private static TaskDescriptor pure(TaskReference reference) {
        return new TaskDescriptor(
                reference,
                ConfigurationSchema.anyObject(),
                TaskDescriptor.Effect.PURE,
                TaskDescriptor.Recovery.REPLAY_SAFE,
                merak.graph.TaskDescriptor.StopContract.NONE);
    }

    static Fixture fixture(String shape) {
        var sources = new AtomicInteger();
        var children = new AtomicInteger();
        var finishes = new AtomicInteger();
        var models = new AtomicInteger();
        var graphs = new GraphRegistry();
        String graphId = "historical." + shape;
        if (shape.equals("agent")) {
            var model =
                    new ReconcilingModelClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("historical.model.query", "1");
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                                ModelRequest request, AgentCallContext context) {
                            throw new AssertionError(
                                    "Saved historical response must not be queried again");
                        }

                        @Override
                        public CompletionStage<ModelResponse> complete(
                                ModelRequest request, AgentCallContext context) {
                            models.incrementAndGet();
                            AgentAction action =
                                    request.usage().modelCalls() == 1
                                            ? new AgentAction.AwaitEvent(
                                                    "historical.agent", List.of(), LIFETIME)
                                            : new AgentAction.Finish(Values.of("answer", 42));
                            return CompletableFuture.completedStage(
                                    new ModelResponse(action, new ModelResponse.Usage(2, 3, 0)));
                        }
                    };
            var limits =
                    AgentLimits.defaults().toBuilder()
                            .maxTurns(5)
                            .maxTokens(1000)
                            .modelTokenReservation(20)
                            .deadline(LIFETIME)
                            .maxApprovalWait(LIFETIME)
                            .build();
            var definition =
                    new AgentDefinition(
                            new TaskReference("historical.model", "1"),
                            model,
                            Values.empty(),
                            "Historical compatibility",
                            new ToolRegistry(),
                            Set.of(),
                            Set.of(),
                            ConfigurationSchema.anyObject(),
                            limits,
                            merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                            java.util.Optional.empty());
            var published =
                    graphs.publish(
                            graphId, "1", "historical.handlers", AgentJobs.graph(definition), null);
            return new Fixture(
                    graphs,
                    published,
                    AgentJobs.job(graphId, published, AgentInput.goal("compatibility"))
                            .withTimeout(LIFETIME),
                    sources,
                    children,
                    finishes,
                    models);
        }
        boolean loop = shape.startsWith("loop"), active = shape.endsWith("active");
        var source = new TaskReference("historical.source", "1");
        var child = new TaskReference("historical.child", "1");
        var finish = new TaskReference("historical.finish", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                pure(source),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    sources.incrementAndGet();
                                                    if (shape.equals("static")) {
                                                        context.setOutput("value", 41);
                                                        context.requestEventWait(
                                                                waitRequest("historical.static"));
                                                    } else if (loop)
                                                        context.requestLoop(
                                                                new LoopRequest(
                                                                        "rounds",
                                                                        Values.of("ordinal", 0),
                                                                        java.util.Optional
                                                                                .empty()));
                                                    else
                                                        context.requestFanOut(
                                                                new FanOutRequest(
                                                                        "items",
                                                                        List.of(
                                                                                new FanOutItem(
                                                                                        "one",
                                                                                        Values.of(
                                                                                                "ordinal",
                                                                                                0)),
                                                                                new FanOutItem(
                                                                                        "two",
                                                                                        Values.of(
                                                                                                "ordinal",
                                                                                                1)))));
                                                })
                        .registerVersion(
                                pure(child),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    children.incrementAndGet();
                                                    int ordinal =
                                                            context.parameters()
                                                                    .require(
                                                                            "ordinal",
                                                                            Integer.class);
                                                    if (loop)
                                                        (ordinal == 0
                                                                        ? LoopStep.next(
                                                                                Values.of(
                                                                                        "ordinal",
                                                                                        1))
                                                                        : LoopStep.finish(
                                                                                Values.of(
                                                                                        "ordinal",
                                                                                        2),
                                                                                Values.of(
                                                                                        "answer",
                                                                                        42)))
                                                                .toValues()
                                                                .asMap()
                                                                .forEach(context::setResult);
                                                    else context.setResult("value", ordinal);
                                                    if (active && ordinal == 1)
                                                        context.requestEventWait(
                                                                waitRequest("historical.child"));
                                                })
                        .registerVersion(
                                pure(finish),
                                (ResumableTaskFactory)
                                        config ->
                                                context -> {
                                                    finishes.incrementAndGet();
                                                    context.setResult("answer", 42);
                                                    if (!shape.equals("static"))
                                                        context.requestEventWait(
                                                                waitRequest("historical.finish"));
                                                });
        var builder = ActorAgentGraph.builder();
        var body =
                ActorAgentGraph.builder()
                        .node("body", List.of(), tasks.bind(child, Values.empty()))
                        .build();
        if (shape.equals("static"))
            builder.node("source", List.of(), tasks.bind(source, Values.empty()));
        else if (loop)
            builder.loopNode(
                    "source",
                    List.of(),
                    new LoopDefinition("rounds", body, LoopLimits.defaults()),
                    tasks.bind(source, Values.empty()));
        else
            builder.fanOutNode(
                    "source",
                    List.of(),
                    new FanOutDefinition(
                            "items",
                            body,
                            FanOutLimits.defaults(),
                            FanOutDefinition.FailurePolicy.COLLECT_ALL,
                            merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                    tasks.bind(source, Values.empty()));
        builder.node("finish", List.of("source"), tasks.bind(finish, Values.empty()));
        var published = graphs.publish(graphId, "1", "historical.handlers", builder.build(), null);
        return new Fixture(
                graphs,
                published,
                MerakJob.published(graphId, published).withTimeout(LIFETIME),
                sources,
                children,
                finishes,
                models);
    }

    private static WaitRequest waitRequest(String key) {
        return new WaitRequest(
                key, Values.empty(), ConfigurationSchema.anyObject(), LIFETIME, 1024);
    }

    static WaitSnapshot waiting(JobHandle handle) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (System.nanoTime() < until) {
            for (var wait : handle.waitSnapshots().values())
                if (wait.phase() == WaitSnapshot.Phase.WAITING) return wait;
            if (handle.completion().toCompletableFuture().isDone())
                throw new IllegalStateException("Historical run ended before its wait");
            Thread.sleep(1);
        }
        throw new TimeoutException("Historical fixture did not reach its wait");
    }

    private static Map<String, Object> document(StoredRun run, String shape) {
        var ref = run.graph();
        return Map.ofEntries(
                Map.entry("shape", shape),
                Map.entry("runId", run.runId().toString()),
                Map.entry("revision", run.revision()),
                Map.entry("ownerEpoch", run.ownerEpoch()),
                Map.entry(
                        "graph",
                        Map.of(
                                "graphId",
                                ref.graphId(),
                                "graphVersion",
                                ref.graphVersion(),
                                "schemaVersion",
                                ref.schemaVersion(),
                                "definitionHash",
                                ref.definitionHash(),
                                "handlerVersion",
                                ref.handlerVersion())),
                Map.entry(
                        "codec",
                        Map.of("type", run.codec().type(), "version", run.codec().version())),
                Map.entry("createdAt", run.createdAt().toString()),
                Map.entry("deadline", run.deadline().orElseThrow().toString()),
                Map.entry("state", run.state().name()),
                Map.entry("suspended", run.suspended()),
                Map.entry(
                        "checkpointEncoding",
                        HistoricalCheckpointEncoding.encode(run.checkpoint())));
    }

    public static void main(String[] args) throws Exception {
        try {
            Class.forName("merak.api.GraphEvolutionRequest");
            throw new IllegalStateException("Fixture generator loaded a post-P9 runtime");
        } catch (ClassNotFoundException expected) {
        }
        var output = Files.createDirectory(Path.of(args[0]));
        var work = Path.of(args[1]);
        Files.createDirectories(work);
        for (var shape : SHAPES) {
            var fixture = fixture(shape);
            var data = new JdbcDataSource();
            data.setURL("jdbc:h2:file:" + work.resolve(shape).toAbsolutePath() + ";WRITE_DELAY=0");
            var commits = new CopyOnWriteArrayList<StoreCommit>();
            try (var connection = data.getConnection();
                    var store = new JdbcRunStore(data)) {
                var recording =
                        (RunStore)
                                Proxy.newProxyInstance(
                                        RunStore.class.getClassLoader(),
                                        new Class<?>[] {RunStore.class},
                                        (proxy, method, arguments) -> {
                                            try {
                                                var result = method.invoke(store, arguments);
                                                if (method.getName().equals("commit")
                                                        && result == RunStore.WriteResult.APPLIED)
                                                    commits.add((StoreCommit) arguments[0]);
                                                return result;
                                            } catch (InvocationTargetException failure) {
                                                throw failure.getCause();
                                            }
                                        });
                try (var engine =
                        MerakEngine.createAndStart(
                                CONFIG.toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(
                                                DurabilityOptions.using(
                                                        recording, fixture.graphs()))
                                        .build())) {
                    var handle =
                            engine.submitDurable(fixture.job())
                                    .toCompletableFuture()
                                    .get(8, TimeUnit.SECONDS);
                    waiting(handle);
                    if (shape.endsWith("active")) {
                        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
                        while (handle.nodeSnapshots().values().stream()
                                        .filter(
                                                node ->
                                                        node.identity().nodeId().equals("body")
                                                                && node.state()
                                                                        == NodeState.SUCCEEDED)
                                        .count()
                                != 1) {
                            if (System.nanoTime() >= until)
                                throw new TimeoutException(
                                        "Historical first child has not completed");
                            Thread.sleep(1);
                        }
                    }
                    engine.suspend(handle.id()).toCompletableFuture().get(8, TimeUnit.SECONDS);
                    var saved = store.load(handle.id()).orElseThrow();
                    var image = new LinkedHashMap<>(document(saved, shape));
                    image.put(
                            "commits",
                            commits.stream()
                                    .map(
                                            commit ->
                                                    Map.of(
                                                            "expectedRevision",
                                                            commit.expectedRevision(),
                                                            "next",
                                                            document(commit.next(), shape),
                                                            "received",
                                                            commit.receivedEventIds().stream()
                                                                    .map(UUID::toString)
                                                                    .toList(),
                                                            "outbox",
                                                            commit.outbox().stream()
                                                                    .map(
                                                                            event ->
                                                                                    Map.of(
                                                                                            "eventId",
                                                                                            event.eventId()
                                                                                                    .toString(),
                                                                                            "runId",
                                                                                            event.runId()
                                                                                                    .toString(),
                                                                                            "sequence",
                                                                                            event
                                                                                                    .sequence(),
                                                                                            "revision",
                                                                                            event
                                                                                                    .revision(),
                                                                                            "type",
                                                                                            event
                                                                                                    .type(),
                                                                                            "metadataEncoding",
                                                                                            HistoricalCheckpointEncoding
                                                                                                    .encode(
                                                                                                            event
                                                                                                                    .metadata())))
                                                                    .toList()))
                                    .toList());
                    new ObjectMapper()
                            .writerWithDefaultPrettyPrinter()
                            .writeValue(output.resolve(shape + ".json").toFile(), image);
                }
            }
        }
    }
}
