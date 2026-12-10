import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.ThreadMXBean;
import merak.*;
import merak.api.*;
import merak.agent.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import java.util.regex.Pattern;

/** Public-JAR qualification: latency matrix, repeated runs/cancellation and real wall-clock soak. */
public final class RuntimeQualification {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();
    private static final long MIB = 1_048_576;
    private final Path output;
    private final Map<String, Object> report = new LinkedHashMap<>();
    private final List<Map<String, Object>> samples = new ArrayList<>();
    private final ScheduledThreadPoolExecutor sdk =
            new ScheduledThreadPoolExecutor(
                    1,
                    action -> {
                        var thread = new Thread(action, "qualification-sdk");
                        thread.setDaemon(true);
                        return thread;
                    });
    private final Map<String, Supplier<MerakJob>> fixtures = new LinkedHashMap<>();
    private final GraphRegistry graphs = new GraphRegistry();
    private final JdbcRunStore store;
    private final MerakEngine engine;
    private JobHandle durable;
    private long runs, cancellations;
    private Map<String, Long> baseline;
    private int histogramSequence;

    private RuntimeQualification(Path output) throws Exception {
        this.output = output;
        Files.createDirectory(output);
        check(
                MerakEngine.class.getResource("MerakEngine.class").toString().startsWith("jar:"),
                "Must use an actual JAR");
        var data = new JdbcDataSource();
        data.setURL("jdbc:h2:file:" + output.resolve("run-store").toAbsolutePath());
        store = new JdbcRunStore(data);
        var wait =
                bound(
                        "qualification.wait",
                        () ->
                                context -> {
                                    context.setResult("answer", 42);
                                    context.requestEventWait(
                                            new WaitRequest(
                                                    "continue",
                                                    Values.empty(),
                                                    ConfigurationSchema.anyObject(),
                                                    Duration.ofHours(2),
                                                    1024));
                                });
        graphs.publish(
                "qualification",
                "1",
                "handlers.1",
                ActorAgentGraph.builder().node("wait", List.of(), wait).build(),
                null);
        engine =
                MerakEngine.createAndStart(
                        QualificationRuntime.configure(
                                MerakConfigurator.builder()
                                        .workerThreads(4)
                                        .queueCapacity(512)
                                        .maxActiveJobs(64)
                                        .maxMaterializedNodes(128)
                                        .eventHistoryCapacity(64)
                                        .build()
                                        .toBuilder()
                                        .extensions(new ExtensionRegistry())
                                        .durability(DurabilityOptions.using(store, graphs))
                                        .build()));
        QualificationRuntime.record(report, engine);
        var configuration = engine.configuration();
        report.put(
                "resource_contract",
                Map.ofEntries(
                        Map.entry("heap_bytes", Runtime.getRuntime().maxMemory()),
                        Map.entry("cpu_budget", Runtime.getRuntime().availableProcessors()),
                        Map.entry("max_active_runs", configuration.maxActiveJobs()),
                        Map.entry(
                                "max_nodes",
                                List.of(
                                        configuration.maxNodesPerRun(),
                                        configuration.maxAdmittedNodes(),
                                        configuration.maxMaterializedNodes())),
                        Map.entry("worker_threads", configuration.workerThreads()),
                        Map.entry(
                                "max_async_operations", configuration.maxInFlightAsyncOperations()),
                        Map.entry("remote_concurrency", sdk.getCorePoolSize()),
                        Map.entry("history_capacity", configuration.eventHistoryCapacity()),
                        Map.entry("storage_mode", "H2_FILE"),
                        Map.entry(
                                "coordination_threads",
                                configuration.runtime().coordinationThreads()),
                        Map.entry(
                                "timer_threads",
                                Map.of(
                                        "backend_budget",
                                        1,
                                        "async_control_budget",
                                        1,
                                        "sdk_budget",
                                        1)),
                        Map.entry(
                                "queue_limits",
                                List.of(
                                        configuration.queueCapacity(),
                                        configuration.compilerQueueCapacity(),
                                        configuration.cancellationQueueCapacity(),
                                        configuration.callbackQueueCapacity(),
                                        configuration.completionQueueCapacity(),
                                        configuration.observerQueueCapacity(),
                                        configuration.runtime().mailboxCapacity(),
                                        configuration.runtime().controlCellCapacity())),
                        Map.entry(
                                "support_threads",
                                List.of(
                                        configuration.compilerThreads(),
                                        configuration.cancellationThreads(),
                                        configuration.callbackThreads(),
                                        configuration.completionThreads(),
                                        configuration.observerThreads())),
                        Map.entry(
                                "payload_limits",
                                Map.of("max_event_bytes", configuration.maxEventBytes())),
                        Map.entry("permission_policy", "fixture-explicit-read-tool-allowlist"),
                        Map.entry(
                                "budget_limits",
                                "fixture-AgentLimits-defaults-with-5-second-deadline"),
                        Map.entry(
                                "retention_policy",
                                Map.of(
                                        "attempts",
                                        configuration.maxRetainedAttemptRecords(),
                                        "events",
                                        configuration.eventHistoryCapacity()))));
        fixtures();
        sdk.setRemoveOnCancelPolicy(true);
        THREADS.setThreadAllocatedMemoryEnabled(true);
        report.put("success", false);
        report.put("started_at", Instant.now().toString());
        report.put("pid", ProcessHandle.current().pid());
        report.put("jdk", System.getProperty("java.version"));
        report.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
        report.put("samples", samples);
        report.put(
                "tolerances",
                Map.of(
                        "heap_growth_bytes",
                        32 * MIB,
                        "futures",
                        256,
                        "actor_cells",
                        64,
                        "control_cells",
                        64,
                        "executor_carriers",
                        64,
                        "handles",
                        16,
                        "metadata",
                        1024));
        report.put(
                "limits",
                List.of(
                        "Local qualification, not a production throughput guarantee",
                        "JVM histograms include the harness and public dependencies",
                        "One live durable wait is an explicit baseline, not a leaked run",
                        "Soak duration is elapsed wall-clock time and is never simulated",
                        "Caller timeout bounds every benchmark operation"));
    }

    private static TaskBinding bound(String name, Supplier<? extends Task> factory) {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference(name, "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        return new TaskRegistry()
                .registerVersion(descriptor, ignored -> factory.get())
                .bind(descriptor.reference(), Values.empty());
    }

    private static Task value() {
        return new Task() {
            @Override
            public void execute(MerakTaskContext context) {
                context.setOutput("value", 42);
                context.setResult("answer", 42);
            }
        };
    }

    private void fixture(String name, ActorAgentGraph graph) {
        fixtures.put(name, () -> MerakJob.of(name, graph).withTimeout(Duration.ZERO));
    }

    public static final class Strategy extends MerakStrategyTask {
        @Override
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postExecute(MerakTaskContext context) {}

        @Override
        public void execute(MerakTaskContext context) {
            context.setOutput("value", 42);
            context.setResult("answer", 42);
        }
    }

    private void fixtures() {
        fixture(
                "noop",
                ActorAgentGraph.builder()
                        .node("n", List.of(), RuntimeQualification::value)
                        .build());
        var blocked = ActorAgentGraph.builder();
        var asynchronous = ActorAgentGraph.builder();
        var deep = ActorAgentGraph.builder();
        var wide = ActorAgentGraph.builder();
        var strategy = ActorAgentGraph.builder();
        for (int index = 0; index < 4; index++)
            blocked.node(
                    "n" + index,
                    List.of(),
                    () ->
                            context -> {
                                Thread.sleep(1);
                                context.setResult("answer", 42);
                            });
        for (int index = 0; index < 8; index++) {
            asynchronous.node(
                    "n" + index,
                    List.of(),
                    () ->
                            new AsyncTask() {
                                @Override
                                public CompletionStage<TaskOutcome> executeAsync(
                                        AsyncTaskContext context) {
                                    var result = new CompletableFuture<TaskOutcome>();
                                    sdk.schedule(
                                            () ->
                                                    result.complete(
                                                            TaskOutcome.result(
                                                                    Values.of("answer", 42))),
                                            1,
                                            TimeUnit.MILLISECONDS);
                                    return result;
                                }
                            });
            strategy.node(
                    "n" + index,
                    index == 0 ? List.of() : List.of("n" + (index - 1)),
                    Strategy::new);
        }
        for (int index = 0; index < 128; index++)
            deep.node(
                    "n" + index,
                    index == 0 ? List.of() : List.of("n" + (index - 1)),
                    RuntimeQualification::value);
        for (int index = 0; index < 64; index++)
            wide.node("n" + index, List.of(), RuntimeQualification::value);
        fixture("blocking", blocked.build());
        fixture("async", asynchronous.build());
        fixture("deep", deep.build());
        fixture("wide", wide.build());
        fixture("strategy", strategy.build());
        fixture(
                "diamond",
                ActorAgentGraph.builder()
                        .node("root", List.of(), RuntimeQualification::value)
                        .node("left", List.of("root"), RuntimeQualification::value)
                        .node("right", List.of("root"), RuntimeQualification::value)
                        .node("tail", List.of("left", "right"), RuntimeQualification::value)
                        .build());
        var child =
                ActorAgentGraph.builder()
                        .node("child", List.of(), RuntimeQualification::value)
                        .build();
        var items =
                java.util.stream.IntStream.range(0, 9)
                        .mapToObj(index -> new FanOutItem("k" + index, Values.of("n", index)))
                        .toList();
        fixture(
                "fanout",
                ActorAgentGraph.builder()
                        .fanOutNode(
                                "scatter",
                                List.of(),
                                new FanOutDefinition(
                                        "items",
                                        child,
                                        FanOutLimits.defaults(),
                                        FanOutDefinition.FailurePolicy.FAIL_FAST,
                                        merak.graph.FanOutDefinition.ResultMode.AGGREGATE),
                                () ->
                                        context ->
                                                context.requestFanOut(
                                                        new FanOutRequest("items", items)))
                        .node(
                                "tail",
                                List.of("scatter"),
                                () ->
                                        context -> {
                                            check(
                                                    FanOutResult.from(context.input("scatter"))
                                                                    .items()
                                                                    .size()
                                                            == 9,
                                                    "Fan-out cardinality");
                                            context.setResult("answer", 42);
                                        })
                        .build());
        var body =
                ActorAgentGraph.builder()
                        .node(
                                "step",
                                List.of(),
                                () ->
                                        context -> {
                                            int n =
                                                    context.parameters()
                                                            .require("n", Integer.class);
                                            var step =
                                                    n == 2
                                                            ? LoopStep.finish(
                                                                    Values.of("n", 3),
                                                                    Values.of("answer", 42))
                                                            : LoopStep.next(Values.of("n", n + 1));
                                            step.toValues().asMap().forEach(context::setResult);
                                        })
                        .build();
        fixture(
                "loop",
                ActorAgentGraph.builder()
                        .loopNode(
                                "loop",
                                List.of(),
                                new LoopDefinition("rounds", body, LoopLimits.defaults()),
                                () ->
                                        context ->
                                                context.requestLoop(
                                                        new LoopRequest(
                                                                "rounds",
                                                                Values.of("n", 0),
                                                                java.util.Optional.empty())))
                        .node(
                                "tail",
                                List.of("loop"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        LoopResult.from(context.input("loop"))
                                                                .output()
                                                                .require("answer", Integer.class)))
                        .build());
        fixtures.put(
                "generated",
                () ->
                        MerakJob.generated("generated", parameters -> child)
                                .withTimeout(Duration.ZERO));
        var tool =
                new ToolDescriptor(
                        new TaskReference("lookup", "1"),
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(2),
                        "lookup",
                        2,
                        0,
                        Set.of("read"),
                        false,
                        merak.agent.CancellationCapability.REQUEST_ONLY);
        var tools =
                new ToolRegistry()
                        .register(
                                tool,
                                (call, context) ->
                                        CompletableFuture.completedStage(Values.of("answer", 42)));
        var limits =
                AgentLimits.defaults().toBuilder()
                        .deadline(Duration.ofSeconds(5))
                        .modelTimeout(Duration.ofSeconds(2))
                        .build();
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) ->
                                CompletableFuture.completedStage(
                                        new ModelResponse(
                                                context.attempt().node().iteration() == 1
                                                        ? new AgentAction.CallTools(
                                                                List.of(
                                                                        new ToolCall(
                                                                                "a",
                                                                                tool.reference(),
                                                                                Values.empty()),
                                                                        new ToolCall(
                                                                                "b",
                                                                                tool.reference(),
                                                                                Values.empty())))
                                                        : new AgentAction.Finish(
                                                                Values.of("answer", 42)),
                                                new ModelResponse.Usage(1, 1, 0))),
                        Values.empty(),
                        "Fixed rules",
                        tools,
                        Set.of(tool.reference()),
                        Set.of("read"),
                        ConfigurationSchema.anyObject(),
                        limits,
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        fixtures.put("agent", () -> AgentJobs.job("agent", definition, AgentInput.goal("answer")));
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }

    private static void until(BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (!condition.getAsBoolean()) {
            check(System.nanoTime() < end, "Quiescence timeout");
            Thread.sleep(2);
        }
    }

    private MerakJobResult finish(JobHandle handle, String fixture) throws Exception {
        QualificationRuntime.verify(handle);
        var result = QualificationRuntime.await(handle, engine);
        check(
                result.isSucceed(),
                fixture
                        + " failed: "
                        + (result.cause() == null
                                ? "no cause"
                                : result.cause().getClass().getName()));
        int answer =
                fixture.equals("agent")
                        ? AgentResult.from(result.result())
                                .output()
                                .require("answer", Integer.class)
                        : result.result().get("answer", Integer.class).get();
        check(answer == 42, "Wrong result: " + fixture);
        runs++;
        return result;
    }

    private void batch(List<String> names, int count) throws Exception {
        for (int offset = 0; offset < count; offset += 16) {
            var handles = new ArrayList<JobHandle>();
            var selected = new ArrayList<String>();
            for (int n = offset; n < Math.min(count, offset + 16); n++) {
                var name = names.get(n % names.size());
                selected.add(name);
                handles.add(engine.submit(fixtures.get(name).get()));
            }
            for (int n = 0; n < handles.size(); n++) finish(handles.get(n), selected.get(n));
        }
    }

    private void cancelBatch(int count) throws Exception {
        for (int offset = 0; offset < count; offset += 16) {
            int size = Math.min(16, count - offset);
            var entered = new CountDownLatch(size);
            var stopped = new CountDownLatch(size);
            var posts = new AtomicInteger();
            var pending = new ArrayList<CompletableFuture<TaskOutcome>>();
            var handles = new ArrayList<JobHandle>();
            for (int index = 0; index < size; index++) {
                var future = new CompletableFuture<TaskOutcome>();
                pending.add(future);
                var graph =
                        ActorAgentGraph.builder()
                                .node(
                                        "cancel",
                                        List.of(),
                                        () ->
                                                new AsyncTask() {
                                                    @Override
                                                    public CompletionStage<TaskOutcome>
                                                            executeAsync(AsyncTaskContext context) {
                                                        context.onCancellation(
                                                                () -> {
                                                                    context
                                                                            .acknowledgeCancellation();
                                                                    stopped.countDown();
                                                                });
                                                        entered.countDown();
                                                        return future;
                                                    }

                                                    @Override
                                                    public void postExecute(
                                                            MerakTaskContext context) {
                                                        posts.incrementAndGet();
                                                    }
                                                })
                                .build();
                handles.add(engine.submit(MerakJob.of("cancel", graph).withTimeout(Duration.ZERO)));
            }
            check(entered.await(15, TimeUnit.SECONDS), "Cancellation tasks did not start");
            for (var handle : handles) check(handle.cancel(), "Cancellation not admitted");
            for (var handle : handles)
                check(
                        handle.completion().toCompletableFuture().get(15, TimeUnit.SECONDS).status()
                                == MerakJobResult.Status.CANCELLED,
                        "Cancellation result changed");
            check(stopped.await(15, TimeUnit.SECONDS), "SDK cancellation not acknowledged");
            until(() -> posts.get() == size);
            for (var future : pending) future.complete(TaskOutcome.result(Values.of("late", 999)));
            for (var handle : handles) {
                check(
                        handle.snapshot().orElseThrow().state() == RunState.CANCELLED,
                        "Late result changed cancellation");
                check(!handle.cancel(), "Terminal handle remains active");
            }
            cancellations += size;
        }
    }

    private WaitSnapshot waiting(JobHandle handle) throws Exception {
        until(
                () ->
                        handle.waitSnapshots().values().stream()
                                .anyMatch(row -> row.phase() == WaitSnapshot.Phase.WAITING));
        return handle.waitSnapshots().values().stream()
                .filter(row -> row.phase() == WaitSnapshot.Phase.WAITING)
                .findFirst()
                .orElseThrow();
    }

    private void startDurable() throws Exception {
        durable =
                engine.submitDurable(
                                MerakJob.published(
                                                "durable",
                                                graphs.resolveVersion("qualification", "1"))
                                        .withTimeout(Duration.ofHours(2)))
                        .toCompletableFuture()
                        .get(15, TimeUnit.SECONDS);
        waiting(durable);
    }

    private void resumeDurable() throws Exception {
        var old = durable;
        engine.suspend(old.id()).toCompletableFuture().get(15, TimeUnit.SECONDS);
        durable = engine.resume(old.id()).toCompletableFuture().get(15, TimeUnit.SECONDS);
        waiting(durable);
        check(!old.cancel(), "Old handle controls resumed owner");
        acknowledge(durable.id());
    }

    private void acknowledge(UUID id) {
        long through = 0;
        for (; ; ) {
            var events = store.pendingEvents(id, 0, 128);
            if (events.isEmpty()) break;
            for (var event : events) {
                check(
                        store.acknowledge(
                                id, store.load(id).orElseThrow().ownerEpoch(), event.eventId()),
                        "Outbox acknowledgement failed");
                through = event.sequence();
            }
        }
        if (through > 0)
            while (store.pruneAcknowledged(
                            id, store.load(id).orElseThrow().ownerEpoch(), through, 128)
                    > 0) {}
    }

    private void quiet() throws Exception {
        until(
                () -> {
                    var resources = engine.resourceStatistics();
                    int live = durable == null ? 0 : 1;
                    return engine.activeJobCount() == live
                            && engine.runningTaskCount() == 0
                            && engine.queuedTaskCount() == 0
                            && engine.runningCompilationCount() == 0
                            && engine.queuedCompilationCount() == 0
                            && resources.admittedNodes() == live
                            && resources.retainedAttemptRecords() == live
                            && resources.activeEventWaits() == live
                            && resources.reservedNodeCells() == 0
                            && resources.materializedNodeCells() == 0
                            && resources.waitingRuns() == 0
                            && engine.asyncStatistics().liveOperations() == 0
                            && engine.asyncOperationStatistics().inFlight() == 0
                            && engine.storageStatistics().reserved() == 0
                            && engine.observationStatistics().callbacks().reserved() == 0
                            && engine.observationStatistics().completions().reserved() == live;
                });
        check(
                engine.resourceStatistics().materializationGrants()
                        == engine.resourceStatistics().materializationReleases(),
                "Actor permits not balanced");
        check(sdk.getQueue().isEmpty(), "SDK queue not drained");
    }

    private Map<String, Long> histogram() throws Exception {
        var path = output.resolve("histogram-" + histogramSequence++ + ".txt");
        var command =
                List.of(
                        Path.of(System.getProperty("java.home"), "bin", "jcmd").toString(),
                        Long.toString(ProcessHandle.current().pid()),
                        "GC.class_histogram");
        var process =
                new ProcessBuilder(command)
                        .redirectErrorStream(true)
                        .redirectOutput(path.toFile())
                        .start();
        check(process.waitFor(30, TimeUnit.SECONDS), "Histogram timeout");
        check(process.exitValue() == 0, "Histogram failed");
        var result = new LinkedHashMap<String, Long>();
        for (var key :
                List.of(
                        "futures",
                        "actor_cells",
                        "control_cells",
                        "executor_carriers",
                        "handles",
                        "metadata")) result.put(key, 0L);
        var line = Pattern.compile("\\s*\\d+:\\s+(\\d+)\\s+\\d+\\s+(\\S+).*");
        for (var text : Files.readAllLines(path)) {
            var match = line.matcher(text);
            if (!match.matches()) continue;
            long count = Long.parseLong(match.group(1));
            String name = match.group(2);
            if (name.equals("java.util.concurrent.CompletableFuture")
                    || name.equals("java.util.concurrent.FutureTask")
                    || name.equals("merak.internal.CallbackFuture"))
                result.merge("futures", count, Long::sum);
            if (name.equals("akka.actor.ActorCell")
                    || name.equals("akka.actor.UnstartedCell")
                    || name.equals("akka.actor.typed.internal.adapter.ActorAdapter"))
                result.merge("actor_cells", count, Long::sum);
            if (name.equals("merak.runtime.control.ControlCells$Cell"))
                result.merge("control_cells", count, Long::sum);
            if (name.equals("merak.runtime.executor.ExecutorBackend$BackendSystem$Carrier"))
                result.merge("executor_carriers", count, Long::sum);
            if (name.equals("merak.internal.DefaultJobHandle"))
                result.merge("handles", count, Long::sum);
            if (name.startsWith("merak.api.")
                    || name.startsWith("merak.graph.GraphPlan")
                    || name.startsWith("merak.internal.NodeSnapshotIndex"))
                result.merge("metadata", count, Long::sum);
        }
        result.put("heap_used", ManagementFactory.getMemoryMXBean().getHeapMemoryUsage().getUsed());
        result.put("threads", (long) THREADS.getThreadCount());
        return result;
    }

    private void sample(String phase, boolean collectHistogram) throws Exception {
        quiet();
        var row = new LinkedHashMap<String, Object>();
        row.put("phase", phase);
        row.put("at", Instant.now().toString());
        row.put("runs", runs);
        row.put("cancellations", cancellations);
        row.put("resources", JSON.convertValue(engine.resourceStatistics(), Map.class));
        row.put("metrics", JSON.convertValue(engine.metrics(), Map.class));
        row.put("storage", JSON.convertValue(engine.storageStatistics(), Map.class));
        if (collectHistogram) {
            var values = histogram();
            row.put("histogram", values);
            if (baseline == null) {
                baseline = values;
                report.put("baseline", baseline);
            } else {
                check(
                        values.get("heap_used") <= baseline.get("heap_used") + 32 * MIB,
                        "Retained heap exceeded predefined tolerance");
                for (var limit :
                        Map.of(
                                        "futures",
                                        256L,
                                        "actor_cells",
                                        64L,
                                        "control_cells",
                                        64L,
                                        "executor_carriers",
                                        64L,
                                        "handles",
                                        16L,
                                        "metadata",
                                        1024L)
                                .entrySet())
                    check(
                            values.get(limit.getKey())
                                    <= baseline.get(limit.getKey()) + limit.getValue(),
                            "Retained " + limit.getKey() + " exceeded predefined tolerance");
            }
        }
        row.put("process_rss_bytes", QualificationRuntime.residentBytes());
        samples.add(row);
        JSON.writerWithDefaultPrettyPrinter()
                .writeValue(output.resolve("progress.json").toFile(), report);
        System.out.println(phase + " runs=" + runs + " cancellations=" + cancellations);
        System.out.flush();
    }

    private void benchmark(int warmup, int count) throws Exception {
        report.put("requested", Map.of("warmup", warmup, "runs", count));
        report.put("allocation_counter", "JDK21_ALL_THREADS_APPROXIMATE_TOTAL");
        var measurements = new ArrayList<Map<String, Object>>();
        report.put("measurements", measurements);
        for (var fixture : fixtures.entrySet()) {
            for (int index = 0; index < warmup; index++)
                finish(engine.submit(fixture.getValue().get()), fixture.getKey());
            var before = allocations();
            long cpuBefore = processCpu();
            long start = System.nanoTime();
            long[] latency = new long[count];
            for (int index = 0; index < count; index++) {
                long began = System.nanoTime();
                finish(engine.submit(fixture.getValue().get()), fixture.getKey());
                latency[index] = System.nanoTime() - began;
            }
            long elapsed = System.nanoTime() - start;
            long serialCpu = processCpu() - cpuBefore;
            long allocated = allocationDelta(before, allocations());
            var result = measurement(fixture.getKey(), latency, elapsed);
            result.put("process_cpu_ns", serialCpu);
            result.put("allocated_bytes_per_run", allocated / (double) count);
            long parallelCpuBefore = processCpu();
            long parallel = System.nanoTime();
            batch(List.of(fixture.getKey()), Math.max(32, count));
            long parallelElapsed = System.nanoTime() - parallel;
            result.put("parallel_process_cpu_ns", processCpu() - parallelCpuBefore);
            result.put("parallel_runs_per_second", Math.max(32, count) * 1e9 / parallelElapsed);
            measurements.add(result);
            sample("benchmark-" + fixture.getKey(), false);
        }
        long[] latency = new long[count];
        long recoveryCpu = 0;
        long recoveryAllocated = 0;
        for (int index = 0; index < warmup + count; index++) {
            startDurable();
            var first = durable;
            engine.suspend(first.id()).toCompletableFuture().get(15, TimeUnit.SECONDS);
            long allocatedBefore = allocations();
            long cpuBefore = processCpu();
            long start = System.nanoTime();
            durable = engine.resume(first.id()).toCompletableFuture().get(15, TimeUnit.SECONDS);
            var wait = waiting(durable);
            check(
                    durable.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                    .toCompletableFuture()
                                    .get(15, TimeUnit.SECONDS)
                                    .status()
                            == EventReceipt.Status.ACCEPTED,
                    "Recovery event rejected");
            finish(durable, "recovery");
            durable = null;
            long elapsed = System.nanoTime() - start;
            long cpu = processCpu() - cpuBefore;
            long allocated = allocationDelta(allocatedBefore, allocations());
            if (index >= warmup) {
                latency[index - warmup] = elapsed;
                recoveryCpu += cpu;
                recoveryAllocated += allocated;
            }
            acknowledge(first.id());
        }
        var recovery = measurement("recovery", latency, Arrays.stream(latency).sum());
        recovery.put("process_cpu_ns", recoveryCpu);
        recovery.put("allocated_bytes_per_run", recoveryAllocated / (double) count);
        measurements.add(recovery);
        report.put(
                "recovery_scope",
                "Existing engine: resume admission, restored wait, event confirmation and final result; setup/suspend excluded");
    }

    /** 与完整成本负载共用任务定义；每格按真实时间采集全部请求，不截掉慢值。 */
    private void decision(long seconds, int warmup) throws Exception {
        report.put("requested", Map.of("seconds", seconds, "warmup", warmup));
        report.put("allocation_counter", "JDK21_ALL_THREADS_APPROXIMATE_TOTAL");
        var measurements = new ArrayList<Map<String, Object>>();
        report.put("measurements", measurements);
        for (var name : List.of("noop", "blocking", "async", "wide", "deep", "agent")) {
            for (int index = 0; index < warmup; index++)
                finish(engine.submit(fixtures.get(name).get()), name);
            quiet();
            var latency = new ArrayList<Long>();
            long allocatedBefore = allocations();
            long cpuBefore =
                    ((com.sun.management.OperatingSystemMXBean)
                                    ManagementFactory.getOperatingSystemMXBean())
                            .getProcessCpuTime();
            long start = System.nanoTime();
            long deadline = start + TimeUnit.SECONDS.toNanos(seconds);
            do {
                long requestStart = System.nanoTime();
                finish(engine.submit(fixtures.get(name).get()), name);
                latency.add(System.nanoTime() - requestStart);
            } while (System.nanoTime() < deadline);
            long elapsed = System.nanoTime() - start;
            long allocated = allocationDelta(allocatedBefore, allocations());
            long cpu =
                    ((com.sun.management.OperatingSystemMXBean)
                                            ManagementFactory.getOperatingSystemMXBean())
                                    .getProcessCpuTime()
                            - cpuBefore;
            var row =
                    measurement(
                            name, latency.stream().mapToLong(Long::longValue).toArray(), elapsed);
            row.put("measurement_seconds", elapsed / 1e9);
            row.put("allocated_bytes_per_run", allocated / (double) latency.size());
            row.put("process_cpu_ns", cpu);
            quiet();
            var live = histogram();
            row.put("live_heap_bytes", live.get("heap_used"));
            row.put("platform_threads", live.get("threads"));
            row.put("errors", 0);
            row.put("rejections", 0);
            row.put("load", "serial-closed-loop");
            row.put("resources", JSON.convertValue(engine.resourceStatistics(), Map.class));
            measurements.add(row);
            sample("decision-" + name, false);
        }
    }

    private static Map<String, Object> measurement(String fixture, long[] latency, long elapsed) {
        long[] sorted = latency.clone();
        Arrays.sort(sorted);
        var result = new LinkedHashMap<String, Object>();
        result.put("fixture", fixture);
        result.put("latency_ns", latency);
        result.put("p50_ns", sorted[(int) ((sorted.length - 1) * .50)]);
        result.put("p95_ns", sorted[(int) ((sorted.length - 1) * .95)]);
        result.put("p99_ns", sorted[(int) ((sorted.length - 1) * .99)]);
        result.put("serial_runs_per_second", latency.length * 1e9 / elapsed);
        return result;
    }

    private static long processCpu() {
        long value =
                ((com.sun.management.OperatingSystemMXBean)
                                ManagementFactory.getOperatingSystemMXBean())
                        .getProcessCpuTime();
        check(value >= 0, "Process CPU counter is unavailable");
        return value;
    }

    private static long allocations() {
        return QualificationRuntime.totalAllocatedBytes();
    }

    private static long allocationDelta(long before, long after) {
        check(after >= before, "Total JVM allocation counter regressed");
        return after - before;
    }

    private void soak(long seconds, int shortRuns, int cancelledRuns) throws Exception {
        var names =
                List.of(
                        "noop",
                        "async",
                        "diamond",
                        "fanout",
                        "loop",
                        "strategy",
                        "generated",
                        "wide",
                        "agent");
        batch(new ArrayList<>(fixtures.keySet()), 64);
        cancelBatch(32);
        startDurable();
        sample("baseline", true);
        long shortBefore = runs, cancelBefore = cancellations;
        for (int offset = 0; offset < shortRuns; offset += 2000) {
            batch(names, Math.min(2000, shortRuns - offset));
            sample("short-" + Math.min(shortRuns, offset + 2000), true);
        }
        for (int offset = 0; offset < cancelledRuns; offset += 500) {
            cancelBatch(Math.min(500, cancelledRuns - offset));
            sample("cancel-" + Math.min(cancelledRuns, offset + 500), true);
        }
        report.put("short_runs_measured", runs - shortBefore);
        report.put("cancellations_measured", cancellations - cancelBefore);
        long start = System.nanoTime(),
                deadline = start + TimeUnit.SECONDS.toNanos(seconds),
                nextSample = start,
                nextResume = start;
        int minute = 0;
        while (System.nanoTime() < deadline) {
            long cycle = System.nanoTime();
            batch(names, 16);
            cancelBatch(1);
            if (System.nanoTime() >= nextResume) {
                resumeDurable();
                nextResume = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            }
            if (System.nanoTime() >= nextSample) {
                sample("soak-minute-" + minute, minute % 5 == 0);
                minute++;
                nextSample = System.nanoTime() + TimeUnit.MINUTES.toNanos(1);
            }
            long rest = TimeUnit.SECONDS.toNanos(1) - (System.nanoTime() - cycle);
            if (rest > 0) TimeUnit.NANOSECONDS.sleep(rest);
        }
        long elapsed = System.nanoTime() - start;
        sample("soak-finished", true);
        report.put("soak_elapsed_seconds", elapsed / 1e9);
        var wait = waiting(durable);
        check(
                durable.signal(wait.event(UUID.randomUUID(), Values.empty()))
                                .toCompletableFuture()
                                .get(15, TimeUnit.SECONDS)
                                .status()
                        == EventReceipt.Status.ACCEPTED,
                "Final durable event rejected");
        finish(durable, "durable");
        durable = null;
        quiet();
        report.put(
                "acceptance_complete",
                shortRuns >= 10000
                        && cancelledRuns >= 2000
                        && elapsed >= TimeUnit.HOURS.toNanos(1));
        report.put("total_runs", runs);
        report.put("total_cancellations", cancellations);
    }

    private void execute(String mode, String[] arguments) throws Exception {
        report.put("mode", mode);
        try {
            if (mode.equals("benchmark"))
                benchmark(Integer.parseInt(arguments[2]), Integer.parseInt(arguments[3]));
            else if (mode.equals("decision"))
                decision(Long.parseLong(arguments[2]), Integer.parseInt(arguments[3]));
            else if (mode.equals("soak"))
                soak(
                        Long.parseLong(arguments[2]),
                        Integer.parseInt(arguments[3]),
                        Integer.parseInt(arguments[4]));
            else throw new IllegalArgumentException("Unknown mode");
            quiet();
            report.put("success", true);
        } catch (Throwable failure) {
            report.put("error", failure.toString());
            throw failure;
        } finally {
            try {
                QualificationRuntime.closeDiagnostics();
                engine.close();
                store.close();
                sdk.shutdownNow();
                check(sdk.awaitTermination(15, TimeUnit.SECONDS), "SDK threads remain");
                until(
                        () ->
                                Thread.getAllStackTraces().keySet().stream()
                                        .noneMatch(
                                                thread ->
                                                        thread.isAlive()
                                                                && thread.getName()
                                                                        .startsWith("merak-")));
                report.put("closed_merak_threads", 0);
            } catch (Throwable failure) {
                report.put("success", false);
                report.put("close_error", failure.toString());
            }
            report.put("total_runs", runs);
            report.put("total_cancellations", cancellations);
            report.put("finished_at", Instant.now().toString());
            JSON.writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length < 4)
            throw new IllegalArgumentException(
                    "output mode seconds-or-warmup runs [cancellations]");
        var qualification = new RuntimeQualification(Path.of(arguments[0]));
        qualification.execute(arguments[1], arguments);
        check(Boolean.TRUE.equals(qualification.report.get("success")), "Qualification failed");
    }
}
