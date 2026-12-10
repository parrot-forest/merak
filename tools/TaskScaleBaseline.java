import com.fasterxml.jackson.databind.ObjectMapper;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.AsyncTask;
import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.graph.ActorAgentGraph;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

/** 大量未完成任务的容量实验；排队任务与真正进入等待的任务分别计数。 */
public final class TaskScaleBaseline {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Duration DEADLINE = Duration.ofSeconds(90);

    private enum Mode {
        MERAK_RUNTIME,
        FUTURE_ASYNC,
        PLATFORM_POOL_BLOCKING,
        VIRTUAL_BLOCKING
    }

    private static long usedHeap() {
        return Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
    }

    private static long retainedHeap() throws InterruptedException {
        System.gc();
        Thread.sleep(80);
        return usedHeap();
    }

    private static long rssKiB() throws Exception {
        var process =
                new ProcessBuilder(
                                "ps",
                                "-o",
                                "rss=",
                                "-p",
                                Long.toString(ProcessHandle.current().pid()))
                        .start();
        String value = new String(process.getInputStream().readAllBytes()).trim();
        if (!process.waitFor(3, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new IllegalStateException("RSS observation failed");
        }
        return Long.parseLong(value);
    }

    private static void await(BooleanSupplier ready, String operation) throws Exception {
        long deadline = System.nanoTime() + DEADLINE.toNanos();
        while (!ready.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("Deadline: " + operation);
            }
            Thread.sleep(2);
        }
    }

    private static final class Backend implements AutoCloseable {
        private final Mode mode;
        private final int requested;
        private final boolean wide;
        private final CompletableFuture<Integer> gate = new CompletableFuture<>();
        private final AtomicInteger entered = new AtomicInteger();
        private final AtomicInteger waiting = new AtomicInteger();
        private final ArrayList<CompletableFuture<Integer>> results = new ArrayList<>();
        private final ArrayList<Runnable> cancellations = new ArrayList<>();
        private final ArrayList<JobHandle> handles = new ArrayList<>();
        private final ExecutorService workers;
        private final MerakEngine engine;
        private final ActorAgentGraph independentGraph;
        private CompletableFuture<Integer> wideResult;
        private int accepted;

        Backend(Mode mode, int requested, boolean wide) {
            this.mode = mode;
            this.requested = requested;
            this.wide = wide;
            independentGraph =
                    mode != Mode.MERAK_RUNTIME
                            ? null
                            : ActorAgentGraph.builder()
                                    .node(
                                            "wait",
                                            List.of(),
                                            () ->
                                                    (AsyncTask)
                                                            context -> {
                                                                byte[] payload =
                                                                        context.parameters()
                                                                                .require(
                                                                                        "payload",
                                                                                        byte[]
                                                                                                .class);
                                                                return parked(payload)
                                                                        .executeAsync(context);
                                                            })
                                    .build();
            workers =
                    mode == Mode.MERAK_RUNTIME
                            ? null
                            : mode == Mode.VIRTUAL_BLOCKING
                                    ? Executors.newVirtualThreadPerTaskExecutor()
                                    : new ThreadPoolExecutor(
                                            4,
                                            4,
                                            0,
                                            TimeUnit.MILLISECONDS,
                                            new ArrayBlockingQueue<>(requested + 16));
            engine =
                    mode != Mode.MERAK_RUNTIME
                            ? null
                            : MerakEngine.createAndStart(
                                    QualificationRuntime.configure(
                                            MerakConfigurator.builder()
                                                    .runtime(scaleRuntime(requested))
                                                    .workerThreads(4)
                                                    .queueCapacity(requested + 16)
                                                    .completionQueueCapacity(requested + 16)
                                                    .callbackQueueCapacity(requested + 16)
                                                    .maxActiveJobs(requested + 16)
                                                    .maxMaterializedNodes(requested + 16)
                                                    .maxInFlightAsyncOperations(requested + 16)
                                                    .maxResourceWaiters(requested + 16)
                                                    .maxNodesPerRun(requested + 16)
                                                    .eventHistoryCapacity(32)
                                                    .build()));
        }

        private AsyncTask parked(byte[] payload) {
            return context -> {
                entered.incrementAndGet();
                waiting.incrementAndGet();
                return gate.whenComplete((value, failure) -> waiting.decrementAndGet())
                        .thenApply(
                                value -> {
                                    if (payload.length != 128)
                                        throw new IllegalStateException("Payload lost");
                                    return new TaskOutcome(
                                            Values.of("answer", value),
                                            Values.of("answer", value),
                                            java.util.Optional.empty(),
                                            java.util.Optional.empty(),
                                            java.util.Optional.empty(),
                                            java.util.Optional.empty(),
                                            java.util.Optional.empty());
                                });
            };
        }

        private void addMerak(JobHandle handle, int expected) {
            handles.add(handle);
            var result =
                    handle.completion()
                            .thenApply(
                                    value -> {
                                        if (!value.isSucceed()) {
                                            throw new IllegalStateException(
                                                    value.status() + ": " + value.cause());
                                        }
                                        int answer =
                                                value.result().require("answer", Integer.class);
                                        if (answer != expected)
                                            throw new IllegalStateException("Wrong result");
                                        return answer;
                                    })
                            .toCompletableFuture();
            results.add(result);
            cancellations.add(handle::cancel);
        }

        void submitOne() {
            byte[] payload = new byte[128];
            if (engine != null) {
                addMerak(
                        engine.submit(
                                MerakJob.of("scale", independentGraph)
                                        .withParameters(Values.of("payload", payload))
                                        .withTimeout(Duration.ofMinutes(4))),
                        42);
            } else if (mode == Mode.FUTURE_ASYNC) {
                entered.incrementAndGet();
                waiting.incrementAndGet();
                var result =
                        gate.whenComplete((value, failure) -> waiting.decrementAndGet())
                                .thenApplyAsync(
                                        value -> {
                                            if (payload.length != 128)
                                                throw new IllegalStateException("Payload lost");
                                            return value;
                                        },
                                        workers);
                results.add(result);
                cancellations.add(() -> result.cancel(false));
            } else {
                var result = new CompletableFuture<Integer>();
                Future<?> work =
                        workers.submit(
                                () -> {
                                    entered.incrementAndGet();
                                    waiting.incrementAndGet();
                                    try {
                                        int value = gate.get(4, TimeUnit.MINUTES);
                                        if (payload.length != 128)
                                            throw new IllegalStateException("Payload lost");
                                        result.complete(value);
                                    } catch (Exception failure) {
                                        result.completeExceptionally(failure);
                                    } finally {
                                        waiting.decrementAndGet();
                                    }
                                });
                results.add(result);
                cancellations.add(
                        () -> {
                            work.cancel(true);
                            result.cancel(false);
                        });
            }
            accepted++;
        }

        void submitWide() {
            if (engine == null) {
                for (int index = 0; index < requested; index++) submitOne();
                wideResult =
                        CompletableFuture.allOf(results.toArray(CompletableFuture[]::new))
                                .thenApplyAsync(
                                        ignored ->
                                                results.stream()
                                                        .mapToInt(CompletableFuture::join)
                                                        .sum(),
                                        workers);
                return;
            }
            var builder = ActorAgentGraph.builder();
            var dependencies = new ArrayList<String>();
            for (int index = 0; index < requested; index++) {
                String id = "n" + index;
                byte[] payload = new byte[128];
                dependencies.add(id);
                builder.node(id, List.of(), () -> parked(payload));
            }
            builder.node(
                    "finish",
                    dependencies,
                    () ->
                            context -> {
                                int sum = 0;
                                for (String dependency : dependencies) {
                                    sum +=
                                            context.input(dependency)
                                                    .require("answer", Integer.class);
                                }
                                context.setResult("answer", sum);
                            });
            addMerak(
                    engine.submit(
                            MerakJob.of("scale-wide", builder.build())
                                    .withTimeout(Duration.ofMinutes(4))),
                    requested * 42);
            accepted = requested;
        }

        void settleRegistration() throws Exception {
            int expected = mode == Mode.PLATFORM_POOL_BLOCKING ? Math.min(4, accepted) : accepted;
            await(() -> entered.get() == expected || hasFailed(), "task registration");
            rejectFailedResults();
            if (engine != null) {
                await(
                        () ->
                                engine.asyncStatistics().waitingOperations() == accepted
                                        || hasFailed(),
                        "async suspension");
                rejectFailedResults();
            }
        }

        boolean hasFailed() {
            return results.stream().anyMatch(CompletableFuture::isCompletedExceptionally);
        }

        private void rejectFailedResults() {
            results.stream()
                    .filter(CompletableFuture::isCompletedExceptionally)
                    .findFirst()
                    .ifPresent(CompletableFuture::join);
        }

        List<Map<String, Object>> probes(int count) throws Exception {
            var observations = new ArrayList<Map<String, Object>>();
            for (int index = 0; index < count; index++) {
                long started = System.nanoTime();
                CompletableFuture<Integer> result;
                Runnable cancel;
                if (engine != null) {
                    var graph =
                            ActorAgentGraph.builder()
                                    .node(
                                            "probe",
                                            List.of(),
                                            () -> context -> context.setResult("answer", 42))
                                    .build();
                    var handle =
                            engine.submit(
                                    MerakJob.of("scale-probe", graph)
                                            .withTimeout(Duration.ofSeconds(5)));
                    result =
                            handle.completion()
                                    .thenApply(
                                            value -> {
                                                if (!value.isSucceed())
                                                    throw new IllegalStateException("Probe failed");
                                                return value.result()
                                                        .require("answer", Integer.class);
                                            })
                                    .toCompletableFuture();
                    cancel = handle::cancel;
                } else {
                    result = new CompletableFuture<>();
                    var work = workers.submit(() -> result.complete(42));
                    cancel =
                            () -> {
                                work.cancel(true);
                                result.cancel(false);
                            };
                }
                boolean completed = false;
                try {
                    if (result.get(250, TimeUnit.MILLISECONDS) != 42) {
                        throw new IllegalStateException("Wrong probe result");
                    }
                    completed = true;
                } catch (java.util.concurrent.TimeoutException deadline) {
                    cancel.run();
                }
                observations.add(
                        Map.of(
                                "completedWithin250ms",
                                completed,
                                "elapsedNanos",
                                System.nanoTime() - started));
            }
            return observations;
        }

        Map<String, Object> resources() {
            var result = new LinkedHashMap<String, Object>();
            result.put("entered", entered.get());
            result.put("waiting", waiting.get());
            result.put("notYetEntered", accepted - entered.get());
            if (workers instanceof ThreadPoolExecutor pool) {
                result.put("workerQueue", pool.getQueue().size());
            }
            if (engine != null) {
                result.put("engine", engine.resourceStatistics());
                result.put("async", engine.asyncStatistics());
                result.put("runtime", engine.runtimeStatistics());
            }
            return result;
        }

        Map<String, Object> finish() throws Exception {
            int cancelled = 0;
            long cancellationStarted = System.nanoTime();
            // 独立运行逐批取消一半，宽图保持完整汇合；不把两种取消语义混算。
            if (!wide) {
                for (int index = 0; index < results.size() / 2; index++) {
                    cancellations.get(index).run();
                    cancelled++;
                    if ((index + 1) % 64 == 0) {
                        int ending = index + 1;
                        await(
                                () ->
                                        results.subList(0, ending).stream()
                                                .allMatch(CompletableFuture::isDone),
                                "batch cancellation");
                    }
                }
                int ending = cancelled;
                await(
                        () ->
                                results.subList(0, ending).stream()
                                        .allMatch(CompletableFuture::isDone),
                        "all cancellations");
                for (int index = 0; index < cancelled; index++) {
                    if (!results.get(index).isCompletedExceptionally()) {
                        throw new IllegalStateException("Cancelled task completed successfully");
                    }
                    if (engine != null
                            && handles.get(index)
                                            .completion()
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS)
                                            .status()
                                    != merak.api.MerakJobResult.Status.CANCELLED) {
                        throw new IllegalStateException(
                                "Cancellation became another terminal status");
                    }
                }
            }
            long cancellationNanos = System.nanoTime() - cancellationStarted;
            var afterCancellation = resources();
            long releaseStarted = System.nanoTime();
            gate.complete(42);
            int successes = 0;
            for (int index = cancelled; index < results.size(); index++) {
                int value = results.get(index).get(90, TimeUnit.SECONDS);
                if (value != (wide && engine != null ? requested * 42 : 42)) {
                    throw new IllegalStateException("Released result mismatch");
                }
                successes++;
            }
            if (wideResult != null && wideResult.get(90, TimeUnit.SECONDS) != requested * 42) {
                throw new IllegalStateException("Wide join result mismatch");
            }
            if (engine != null) {
                await(
                        () ->
                                engine.activeJobCount() == 0
                                        && engine.materializedNodeCount() == 0
                                        && engine.asyncStatistics().liveOperations() == 0,
                        "Merak resource drain");
            }
            // 取消未必解除上游依赖；由上游完成回调或阻塞任务finally实际归还计数。
            await(() -> waiting.get() == 0, "wait registration drain");
            if (workers instanceof ThreadPoolExecutor pool) {
                await(
                        () -> pool.getQueue().isEmpty() && pool.getActiveCount() == 0,
                        "platform queue drain");
            }
            long releaseNanos = System.nanoTime() - releaseStarted;
            var recovered = probes(8);
            if (recovered.stream()
                    .anyMatch(row -> !Boolean.TRUE.equals(row.get("completedWithin250ms")))) {
                throw new IllegalStateException("Light service did not recover");
            }
            return Map.of(
                    "cancelledIndependentRuns",
                    cancelled,
                    "successfulResultHandles",
                    successes,
                    "successfulTasks",
                    wide ? requested : successes,
                    "cancellationNanos",
                    cancellationNanos,
                    "releaseAndDrainNanos",
                    releaseNanos,
                    "resourcesAfterCancellationBeforeRelease",
                    afterCancellation,
                    "recoveryProbes",
                    recovered,
                    "drainedResources",
                    resources());
        }

        @Override
        public void close() throws Exception {
            gate.complete(42);
            if (engine != null) engine.close();
            if (workers != null) {
                workers.shutdownNow();
                if (!workers.awaitTermination(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Task workers remain");
                }
            }
        }
    }

    private static Map<String, Object> measure(Mode mode, int requested, boolean wide)
            throws Exception {
        var row = new LinkedHashMap<String, Object>();
        row.put("requested", requested);
        row.put("shape", wide ? "wide" : "independent");
        long started = System.nanoTime();
        try (var backend = new Backend(mode, requested, wide)) {
            if (backend.engine != null) {
                QualificationRuntime.record(row, backend.engine);
            }
            long baseline = retainedHeap();
            row.put("baselineRetainedHeapBytes", baseline);
            if (wide) {
                backend.submitWide();
                row.put("accepted", backend.accepted);
            } else {
                while (backend.accepted < requested) {
                    int batch = Math.min(64, requested - backend.accepted);
                    for (int index = 0; index < batch; index++) backend.submitOne();
                    row.put("accepted", backend.accepted);
                    backend.settleRegistration();
                    if (backend.accepted % 1024 == 0
                            && retainedHeap() > Runtime.getRuntime().maxMemory() * 0.60) {
                        row.put("capacityStop", "60-percent-retained-heap-watermark");
                        break;
                    }
                }
            }
            backend.settleRegistration();
            row.put("registrationNanos", System.nanoTime() - started);
            row.put("accepted", backend.accepted);
            row.put("fullRequestedScaleReached", backend.accepted == requested);
            row.put("heldResources", backend.resources());
            long held = retainedHeap();
            row.put("heldRetainedHeapBytes", held);
            row.put(
                    "estimatedRetainedBytesPerAcceptedTask",
                    Math.max(0, held - baseline) / (double) backend.accepted);
            row.put("rssKiB", rssKiB());
            row.put("platformThreads", ManagementFactory.getThreadMXBean().getThreadCount());
            row.put("lightProbesWhileHeld", backend.probes(8));
            Thread.sleep(500);
            row.put("heldRetainedHeapAfter500msBytes", retainedHeap());
            row.put("completion", backend.finish());
            row.put("success", true);
        } catch (Throwable failure) {
            row.put("success", false);
            row.put("error", failure.toString());
        }
        return row;
    }

    private static merak.runtime.RuntimeConfiguration scaleRuntime(int requested) {
        var defaults = merak.runtime.RuntimeConfiguration.defaults();
        int capacity = Math.addExact(Math.multiplyExact(requested, 3), 32);
        // 目标规模已经决定作业/节点/异步及工作队列额度，控制通知也必须同样显式有界。
        // 每个目标最多覆盖开始/完成2、异步进度4、完成登记1及子单元停止1个通知；
        // 16个轻探针余量和64个固定初始化/定时通知不随协调后端或执行配置改变。
        int messages =
                Math.max(
                        defaults.mailboxCapacity(),
                        Math.addExact(Math.multiplyExact(Math.addExact(requested, 16), 8), 64));
        return new merak.runtime.RuntimeConfiguration(
                defaults.defaultBackend(),
                defaults.allowedBackends(),
                defaults.coordinationThreads(),
                messages,
                capacity,
                defaults.eventsPerTurn());
    }

    public static void main(String[] arguments) throws Exception {
        Path output = Path.of(arguments[0]);
        Mode mode = Mode.valueOf(arguments[1]);
        boolean quick = arguments.length > 2 && arguments[2].equals("quick");
        Files.createDirectory(output);
        var rows = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("pid", ProcessHandle.current().pid());
        report.put("started_at", java.time.Instant.now().toString());
        report.put("mode", mode.name());
        report.put("javaVersion", System.getProperty("java.version"));
        report.put("heapMaxBytes", Runtime.getRuntime().maxMemory());
        report.put("businessWorkers", 4);
        report.put("payloadBytesPerTask", 128);
        report.put("control_budget_contract_version", 1);
        report.put("measurements", rows);
        report.put(
                "limits",
                List.of(
                        "Synthetic wait with no remote I/O; retained tasks are not remote in-flight requests.",
                        "Merak includes run state, budgets and observability; Future comparators do not.",
                        "Queue capacity and Merak admission/async/node/control limits are explicitly sized to the requested scale.",
                        "Control cells are 3*N+32; mailbox messages are max(4096,8*(N+16)+64), identical for both backends and all execution domains; production defaults are unchanged.",
                        "Platform pool has four blocking workers; queued tasks are not entered waits.",
                        "Virtual scheduler has four carriers, maximum eight; virtual tasks are counted separately.",
                        "Independent tasks cancel half in batches of 64; wide graph releases all to validate join.",
                        "Heap watermark stops are observed safe bounds, not theoretical maximum capacities.",
                        "Retained heap uses explicit GC and includes retained result handles; RSS includes JVM native memory."));
        for (boolean wide : List.of(false, true)) {
            int[] scales =
                    quick
                            ? new int[] {256}
                            : wide
                                    ? new int[] {256, 2048, 8192}
                                    : new int[] {256, 2048, 8192, 32768};
            for (int scale : scales) {
                var row = measure(mode, scale, wide);
                rows.add(row);
                System.out.println(mode + " " + row);
                JSON.writerWithDefaultPrettyPrinter()
                        .writeValue(output.resolve("report.json").toFile(), report);
            }
        }
        report.put(
                "success", rows.stream().allMatch(row -> Boolean.TRUE.equals(row.get("success"))));
        report.put(
                "closed_merak_threads",
                Thread.getAllStackTraces().keySet().stream()
                        .filter(thread -> thread.isAlive() && thread.getName().startsWith("merak-"))
                        .count());
        JSON.writerWithDefaultPrettyPrinter()
                .writeValue(output.resolve("report.json").toFile(), report);
        if (!Boolean.TRUE.equals(report.get("success"))) {
            throw new IllegalStateException("Scale rows failed; partial evidence retained");
        }
    }
}
